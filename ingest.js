// The Global Aggregate — ingestion script (Phase 2: multi-source)
//
// GNews removed (2026-08-04): its free tier is explicitly "non-commercial
// only" per GNews's own ToS -- going public means this is now a real
// compliance issue, not a cost one, regardless of whether the site has
// any monetization yet. Checked actual coverage impact before removing:
// every country GNews used to serve already has substantial redundant
// coverage from RSS (e.g. India: 26 distinct sources / 584 articles in
// 48h, Indonesia: 18 sources / 384 articles) -- removing it costs close
// to nothing in practice. Countries it used to fill now fall through to
// NewsData.io then Currents via the existing cap-based allocation below,
// unchanged otherwise.
//
// Two remaining free APIs:
//   - NewsData.io   (~200 req/day free)  -> 20 countries
//   - Currents API  (~1,000 req/day free) -> absorbs everything else
//
// At current caps, running every 3 hours (8 runs/day) stays safely under
// both providers' limits with real margin.

const { createClient } = require('@supabase/supabase-js');
const countries = require('./countries.json');

const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;
const NEWSDATA_API_KEY = process.env.NEWSDATA_API_KEY;
const CURRENTS_API_KEY = process.env.CURRENTS_API_KEY;

const required = {
  SUPABASE_URL,
  SUPABASE_SERVICE_ROLE_KEY,
  NEWSDATA_API_KEY,
  CURRENTS_API_KEY,
};
// Only enforced when this file is run directly (node ingest.js), which needs
// all 4. ingest-rss.js requires this file just to reuse the filtering
// functions below -- it doesn't touch NewsData/Currents at all, so it
// shouldn't be blocked by their secrets being absent. This check used to run
// unconditionally at module load time, which meant simply requiring this
// file from ingest-rss.js killed the whole process immediately, before
// ingest-rss.js's own main() ever got a chance to run. ingest-rss.js does
// its own check for the 2 secrets it actually needs.
if (require.main === module) {
  const missing = Object.entries(required)
    .filter(([, v]) => !v)
    .map(([k]) => k);
  if (missing.length > 0) {
    console.error(`Missing required secrets: ${missing.join(', ')}. Check your GitHub secrets.`);
    process.exit(1);
  }
}

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Normalizes various category label formats onto our fixed MVP topic list.
// Anything unrecognized falls back to "World".
//
// The 3 JSON APIs always give plain strings here, but RSS/XML parsing (via
// xml2js, which rss-parser uses internally) can produce complex objects for
// <category> elements instead of simple strings -- sometimes null-prototype
// objects with no toString()/valueOf(), which makes a plain String(x) call
// throw "Cannot convert object to primitive value" rather than just
// returning "[object Object]". That crashed an entire ingestion run instead
// of just falling back to "World" for one bad value -- safeStringify below
// never throws, regardless of what shape the input turns out to be.
function safeStringify(value) {
  if (typeof value === 'string') return value;
  if (value == null) return '';
  try {
    return String(value);
  } catch {
    return '';
  }
}

// Keyword fallback for when a source provides no useful category data at
// all -- NewsData/Currents sometimes omit categories entirely. Without
// this, every one of those articles silently defaulted to "World"
// regardless of actual content -- confirmed via a live data audit showing
// 89% of all 25,000+ stored articles tagged "World", an implausible real
// distribution. Checked against the title only (descriptions vary too much
// in structure to be a reliable keyword signal); ordered so more specific
// terms are checked first to avoid one word swallowing another category
// (e.g. "election" should win Politics even if the same headline also says
// "market").
// Data audit (2026-07-28) found 81%+ of recent articles defaulted to
// 'World' -- traced to two causes: (1) most sources' feeds genuinely don't
// carry per-item category tags (confirmed on BBC, Guardian, NDTV, NYT,
// Times of India -- all 90%+ World despite mapTopic checking categories
// first), so nearly everything falls to the title-keyword fallback, and (2)
// that fallback was too narrow (5-6 words per topic) to catch normal news
// phrasing. Expanded substantially below -- same structure, much wider net.
const TOPIC_KEYWORDS = [
  // NEW (2026-08-16): war/conflict terms added -- previously major conflict
  // stories (e.g. "Israeli airstrikes killed 11 people in South Lebanon",
  // "12 killed in overnight strikes in Ukraine and Russia") fell through
  // to the World default because this list only had "military coup" and
  // "martial law", not active-conflict language. Kept to compound/
  // unambiguous terms (airstrike, missile strike, drone strike) rather
  // than bare "war" or "strike" alone, which are too ambiguous (trade
  // war, culture war, labor strike -- already separately covered by
  // "strike action" above) and would over-match.
  ['Politics', /\b(election|president|prime minister|parliament|senate|congress|minister|government shutdown|coup|referendum|impeach|cabinet reshuffle|ruling party|opposition leader|governor|mayor|lawmaker|legislation|bill passed|policy|diplomat|embassy|sanctions|treaty|summit|geopolit|military coup|martial law|protest|demonstrators|rally|strike action|human rights|constitution|judiciary|supreme court|verdict|lawsuit|corruption|scandal|resign(ed|ation)?|coalition|vote|ballot|campaign trail|foreign minister|un security council|nato|diplomatic|airstrikes?|air strikes?|missile strikes?|drone strikes?|rocket attacks?|invasion|invaded|ceasefire|shelling|artillery barrage|warplanes?|war crimes|battlefield|front ?line|ground offensive|troops advance|combat zone)\b/i],
  ['Business', /\b(stock market|shares|earnings|ipo|merger|acquisition|gdp|inflation|interest rate|central bank|bankruptcy|ceo|revenue|quarterly (results|profit)|economy|economic|trade deal|tariff|export|import|investment|investor|startup funding|venture capital|market cap|currency|exchange rate|unemployment|jobs report|manufacturing|supply chain|oil price|commodity|banking sector|fiscal|budget deficit|subsidy|price hike|cost of living|retail sales|corporate|industry|factory)\b/i],
  ['Tech', /\b(smartphone|artificial intelligence|\bai\b|software|app store|cybersecurity|data breach|chip(maker)?|semiconductor|startup|silicon valley|social media platform|tech giant|app launch|digital platform|internet access|broadband|telecom|5g|satellite launch|space agency|electric vehicle|ev market|robot|automation|data center|cloud computing|crypto|blockchain|innovation hub)\b/i],
  ['Sports', /\b(championship|tournament|world cup|olympics|match|goal|coach|athlete|league|medal|final score|clinch(ed)? the title|boxing|title fight|heavyweight|knockout|football|soccer|cricket\w*|basketball|tennis|marathon|stadium|referee|squad|qualify(ing)?|semifinal\w*|quarterfinal\w*|quarter-final\w*|grand slam|premier league|fifa|uefa|striker|midfielder)\b/i],
  ['Health', /\b(vaccine|hospital|outbreak|virus|disease|pandemic|who\b|health ministry|clinical trial|surgeon|patient(s)?|healthcare|medical|doctors|nurses|epidemic|infection|mental health|malaria|cholera|maternal health|public health|drug approval|medicine shortage|life expectancy|malnutrition)\b/i],

  // NEW (2026-12-15): second-tier keyword pass. A live sample of 40 recent
  // 'World' rows found ~14 clearly mis-tagged (business, sports, health,
  // politics), because the lists above only match exact word forms:
  // `election` does not match "elections", `impeach` does not match
  // "impeachment", `geopolit` does not match "geopolitical", etc. (the
  // trailing \b needs a word boundary right after the stem). These entries sit
  // AFTER the originals, so anything the originals already classify keeps its
  // topic -- this pass can only move a row out of the World default.
  ['Politics', /\b(elections?|electoral|impeach\w*|geopolit\w*|national assembly|senators?|lawmakers|parliamentar\w+|prime ministers?|presidents?|ministers?|opposition|politicians?|diplomats?|summits?|treaties|protest(s|ers)?|ceasefires?|peace (talks|deal|plan)|sanctioned|high court|constitutional court|court of appeal|prosecutors?|indict\w+|extradit\w+|troops|soldiers|armed forces|missiles?|\d+ drones|drone attacks?)\b/i],
  ['Business', /\b(banking|bank loans?|bank of|central banks?|loans?|lenders?|mortgages?|financing|investors?|investments?|reserves|retailers?|suppliers?|supermarkets?|prices?|taxes|taxation|levy|salaries|wages|pensions?|debts?|imf|world bank|idb|adb|opec|profits?|exports?|imports?|tariffs|entrepreneurs?|stocks?|crude|petrol|inflation|financial|finance|billion|trillion)\b/i],
  ['Tech', /\b(outages?|microsoft|azure|aws|google|apple|iphone|android|openai|chatgpt|nvidia|tesla|spacex|tiktok|instagram|whatsapp|facebook|hack(ed|ers?|ing)|ransomware|cyber\w*|algorithms?|gadgets?|telecoms?|laptops?|technology)\b/i],
  ['Sports', /\b(bcci|ipl|rugby|cricketers?|wickets?|innings|fixtures?|nba|nfl|nhl|mlb|mls|formula (1|one)|f1|grand prix|olympic\w*|paralympic\w*|athletics|athletes?|swimmers?|sprinters?|footballers?|goalkeepers?|test (match|series|cricket)|odi|t20|cup final|league (title|table|cup)|transfer (window|deadline)|relegat\w+|wrestl\w+|ufc|mma|cyclists?)\b/i],
  ['Health', /\b(vaccinat\w+|typhoid|cancers?|diabetes|tuberculosis|dengue|hiv|measles|polio|mpox|ebola|covid\w*|flu|clinics?|health|hospitals?|medic(ine|ines|al|ation)|wellbeing|nutrition|obesity|pregnan\w+|maternal|pharma\w*|surgery|nurses?|doctors?|physicians?|diseases?|illness\w*)\b/i],
];

function mapTopic(rawCategory, title) {
  if (rawCategory) {
    const cats = Array.isArray(rawCategory) ? rawCategory : [rawCategory];
    // Check every category, not just the first -- a source might tag
    // something ["Top Stories", "Politics"] with the useful category listed
    // second, same reasoning as hasExcludedCategory below.
    for (const cat of cats) {
      const normalized = safeStringify(cat).toLowerCase();
      if (normalized.includes('polit')) return 'Politics';
      if (normalized.includes('business') || normalized.includes('economy') || normalized.includes('finance')) return 'Business';
      if (normalized.includes('tech')) return 'Tech';
      if (normalized.includes('sport')) return 'Sports';
      if (normalized.includes('health')) return 'Health';
    }
  }
  if (title) {
    const normalizedTitle = safeStringify(title);
    for (const [topic, pattern] of TOPIC_KEYWORDS) {
      if (pattern.test(normalizedTitle)) return topic;
    }
  }
  return 'World';
}

// Category names that indicate content is local/lifestyle/entertainment
// rather than national or international news -- checked against the SAME
// raw category data mapTopic reads above, which previously got discarded
// (anything unrecognized just fell into the generic "World" bucket).
// Checks every category on an item, not just the first, since a source
// might tag something ["Top Stories", "Entertainment"] with the excluded
// category listed second.
//
// This is deliberately a structural fix rather than a title-text one:
// testing showed regex patterns built from a sample of junk titles caught
// only ~1% of the real problem in the two sources they were built from
// (title phrasing is too varied to generalize). This instead trusts the
// source's OWN editorial categorization, which is a much stronger signal
// and costs nothing extra -- it's data already being downloaded, just
// unused until now.
const EXCLUDED_CATEGORIES = [
  'entertainment', 'bollywood', 'hollywood', 'celebrity', 'celebrities',
  'lifestyle', 'fashion', 'beauty', 'food', 'recipe', 'travel',
  'city', 'cities', 'local', 'metro',
  'opinion', 'editorial', 'blog', 'astrology', 'horoscope', 'gossip',
];

// 'crime' is checked separately from the plain-substring list above because
// a blanket substring match caught genuinely significant national/
// international categories along with the hyperlocal police-blotter
// content it was meant to catch -- confirmed via a live data audit showing
// ZERO articles matching "terror" anywhere in the title across 25,000+
// stored articles, an implausible result given real-world events in this
// period. Categories like "War Crimes," "Crimes Against Humanity,"
// "Organized Crime," "Financial Crime," and anything terrorism-related were
// being excluded identically to "Crime Blotter" or "Local Crime." This
// qualifier list lets a "crime"-containing category through if it also
// signals real significance, rather than assuming every "crime" tag means
// a local police report.
const SIGNIFICANT_CRIME_QUALIFIERS = [
  'war', 'humanity', 'organized', 'organised', 'financial', 'international',
  'cyber', 'hate crime', 'trafficking', 'corruption', 'terror', 'genocide',
  'national',
];

function hasExcludedCrimeCategory(normalized) {
  if (!normalized.includes('crime')) return false;
  if (SIGNIFICANT_CRIME_QUALIFIERS.some((q) => normalized.includes(q))) return false;
  return true;
}

// A handful of 'local'/'city'/'metro'-tagged sources are single-city or
// single-island national outlets, where that categorization IS the national
// news, not a hyperlocal subsection distinct from it (the distinction the
// EXCLUDED_CATEGORIES list above was written for). Confirmed via two
// consecutive real runs (2026-07-28): barbadostoday.bb and ewnews.com
// (Bahamas) were losing 90-100% of their content specifically to this
// exclusion, every run -- these are Barbados's and the Bahamas's own
// national press, not local-interest noise. Only the 'local'/'city'/'metro'
// terms are exempted for these sources; genuinely excludable categories
// (entertainment, horoscope, etc.) still apply normally.
const LOCAL_CATEGORY_EXEMPT_SOURCES = ['barbadostoday.bb', 'ewnews.com', 'iwnsvg.com', 'total-montenegro-news.com'];
const HYPERLOCAL_TERMS = ['city', 'cities', 'local', 'metro'];

function hasExcludedCategory(rawCategory, source) {
  if (!rawCategory) return false;
  const exemptHyperlocal = source && LOCAL_CATEGORY_EXEMPT_SOURCES.some((s) => source.toLowerCase().includes(s));
  const cats = Array.isArray(rawCategory) ? rawCategory : [rawCategory];
  return cats.some((cat) => {
    const normalized = safeStringify(cat).toLowerCase();
    if (hasExcludedCrimeCategory(normalized)) return true;
    return EXCLUDED_CATEGORIES.some((excluded) => {
      if (exemptHyperlocal && HYPERLOCAL_TERMS.includes(excluded)) return false;
      return normalized.includes(excluded);
    });
  });
}

// Filters out obvious non-news content (classified listings, SEO spam pages,
// betting/promo content, listicles, etc.) that free-tier news APIs sometimes
// mis-categorize as news. Grouped by category so it's easier to extend later.
const JUNK_PATTERNS = [
  // Classifieds / listings
  /for sale near/i,
  /used .* for sale/i,
  /autos on [\w.]+\.com/i,
  /real estate listings?/i,
  /homes? for sale/i,
  /jobs? near you/i,
  /hiring near/i,
  /\bclassifieds?\b/i,

  // Betting / gambling promos
  /promo code/i,
  /bonus code/i,
  /free bet/i,
  /risk-free bet/i,
  /odds boost/i,
  /betting offer/i,
  /\bsportsbook\b/i,
  /welcome bonus/i,
  /sign-?up bonus/i,
  /deposit bonus/i,
  /\bparlay\b/i,
  /bet \$?\d+/i,
  /get \$?\d+ (for|when|on)/i,
  /\b(bet|betting) (bonus|offer|promo)\b/i,
  /\b(dabble|draftkings|fanduel|betmgm|caesars sportsbook|pointsbet|bet365)\b/i,

  // "How to watch" / streaming guides (almost never real news)
  /how to watch .*(for free|live|online|stream)/i,
  /where to watch/i,
  /live stream(ing)? (guide|free|online)?/i,
  /watch .* online free/i,

  // Coupons / deals / shopping
  /\bcoupons?\b/i,
  /discount code/i,
  /\d+% off\b/i,
  /deal of the day/i,
  /best deals?\b/i,
  /price drop/i,
  /\bshop the sale\b/i,

  // Horoscope / astrology
  /\bhoroscope\b/i,
  /\bzodiac\b/i,
  /\bastrology\b/i,

  // Listicle / quiz / engagement-bait
  /you won.?t believe/i,
  /\bquiz\b/i,
  /which .* are you\??$/i,
  /\btop \d+\b.*(things|reasons|ways) (you|to)/i,
  // NEW: buying-guide/roundup listicles (e.g. "Best used hybrid cars under $50,000")
  /\bbest .{0,40}(under|over) \$\d/i,
  // NEW: generic "best X to buy in [year]" roundups -- found via RSS pipeline testing,
  // the price-threshold pattern above didn't catch this broader listicle format
  /\bbest .{0,40}\b(to buy|to buy in \d{4}|of \d{4})\b/i,

  // Lottery / sweepstakes / giveaways
  /lottery numbers/i,
  /\bpowerball\b/i,
  /mega millions/i,
  /winning numbers/i,
  /\bsweepstakes\b/i,
  /\bgiveaway\b/i,

  // Sponsored / ad markers
  /\bsponsored\b/i,
  /\badvertisement\b/i,
  /\(ad\)/i,
  /paid partnership/i,

  // Non-news content mis-tagged by aggregators (e.g. GitHub repos showing up as "Tech" news)
  /^github - /i,
  // NEW: product/tool listing pages (e.g. "Desunofier - Make Suno AI Songs Sound More Human | InstaSong")
  /^[\w\s]+ - make .{0,60}\|/i,

  // Obituaries / memorial notices (not national news)
  /\bobituar(y|ies)\b/i,
  /in loving memory of/i,
  /ways to support the family/i,

  // Hyperlocal government/community news (not national news)
  /\bHOA\b/i,
  /homeowners? association/i,
  /\bcity council\b/i,
  /\bzoning\b/i,
  /\bschool board\b/i,
  /\bcounty commission(er)?\b/i,
  /\btownship\b/i,
  /\bplanning commission\b/i,
  /\bboard of education\b/i,
  // NEW: hyperlocal human-interest / nonprofit PR (e.g. "Single mother moves from homelessness to new Carson apartment")
  /\bhomeless(ness)? .{0,40}(apartment|nonprofit|shelter)\b/i,

  // NEW: dev-blog / tutorial content mis-tagged as Tech news
  /\b(deprecated|WP-CLI|npm install|git commit|stack trace)\b/i,

  // NEW: travel-guide / content-farm articles, mostly surfaced via the
  // Google News fallback (search-result items carry no clean category
  // tag the way native RSS feeds do, so EXCLUDED_CATEGORIES can't catch
  // this the normal way). Found via live spot-check: "Iceland Travel
  // Guide: Volcanoes, Glaciers, Hot Springs and More - thezebra.org".
  // Deliberately narrow -- targets guide/listicle framing specifically,
  // not the word "travel" alone, so genuine travel-policy/advisory/ban
  // news isn't caught.
  /\btravel guide\b/i,
  /\bthings to (do|see) in\b/i,
  /\bbest time to visit\b/i,
  /^i (went|traveled|travelled) to\b.*\b(experience|discover)\b/i,
  /\bwhere to (stay|eat) in\b/i,
  /\b\d+ (best|top) (places|things) (to|in)\b/i,
  // NEW (2026-08-15): "Skip X's Crowds and Do Y Instead" travel-listicle
  // framing, found via live audit on the Google News country-fallback path
  // (e.g. "Skip Iceland's Crowds and Hike This Otherworldly National Park
  // Instead - backpacker.com", tagged IS/World). Also independently caught
  // a US shopping listicle ("Skip the $120 lash extensions...") -- same
  // "skip X, do/buy Y instead" clickbait shape regardless of topic.
  /^skip .+ (crowds|and|instead)\b/i,

  // NEW: LinkedIn-repost articles where a full lead paragraph gets
  // dumped into the title field with a "Read more: ... - LinkedIn"
  // suffix, instead of a real headline (found via live spot-check on a
  // Google News search result). Narrow -- targets this specific suffix
  // shape, not long titles generally, since legitimately long real
  // headlines exist.
  /read more:.{0,80}-\s*linkedin\s*$/i,

  // Human-interest clickbait framing
  /\bfinally achiev\w+/i,
  /heartbreaking (setback|journey)/i,
  /against all odds/i,

  // NEW: generic section-header / non-article titles found via a live
  // data audit -- these are section labels or classified-ad categories
  // that leaked through as if they were real headlines (e.g. "SPORTS
  // BRIEFS", "Tender Notice", "Crime News"), plus numeric-only titles
  // (e.g. "15389") that look like a leaked internal ID rather than a
  // real headline. Anchored to the whole title (^...$) so this doesn't
  // catch a real headline that merely contains one of these words.
  /^(sports briefs?|tender notice|crime news|break time|taxi qu?otes|classifieds?|obituar(y|ies))$/i,
  /^\d+$/,

  // NEW (2026-08-04): wire photo captions and non-article page titles
  // found via a live audit -- 100% arriving via the Google News fallback
  // for thin/small countries, where a single generic AP wire photo
  // caption (e.g. "APTOPIX Bolivia Lord of Great Power") gets reprinted
  // verbatim by dozens of unrelated small US local papers, and each
  // reprint surfaces as a separate "article" via search. All three
  // patterns are explicit, safe signals with no realistic false-positive
  // risk against genuine headlines.
  /^aptopix\b/i,
  /^press release\s*[-:]/i,
  /\bplayer profile\b/i,
  /\bfam trip\b/i,
  // NEW (2026-08-15): recurring newsletter photo-gallery format, found via
  // live audit -- "I have a picture for you! 08 August-14 August 2026"
  // (dailymaverick.co.za/ZA) is a weekly reader-photo digest, not a news
  // story, and repeats verbatim (only the date range changes) every week.
  // "Photo of the Day" is the same non-article shape from a different
  // source (havanatimes.org/CU) -- a recurring caption slot, not a
  // discrete headline.
  /^i have a (picture|photo) for you\b/i,
  /\bphoto of the (day|week)\s*$/i,
  // NEW: gossip/tabloid content found via live audit (legit.ng carrying
  // "Adult film actress...shares new bedroom video" and "...sharing
  // hugs...in trending video" style content). Tested against genuine
  // entertainment news (award wins, movie deals) to avoid over-blocking.
  /\b(bedroom video|adult film|stuns (fans|in)|flaunt(s|ing)?\s+(her|his)?\s*(curves|body)|shares?\s+(new\s+|sultry\s+|racy\s+)?(bedroom|nude|topless)|trending video)\b/i,

  // NEW: raw wire-service slugs that never got formatted into a real headline
  // (e.g. "(SP)U.S.-HOUSTON-FOOTBALL-FIFA WORLD CUP-TRAINING-CANADA")
  /^\(SP\)/i,

  // NEW: Reddit-formatted titles/threads mis-tagged as news
  /\[link\]\s*\[comments\]/i,
  /^\/u\/\w+/i,

  // NEW: hyperlocal state-court rulings on narrow personal/civil matters --
  // found via real sample of indianexpress.com/timesofindia content
  // (2026-07-16). Deliberately targets STATE High Courts combined with a
  // narrow personal outcome, not "Supreme Court" (which is more often
  // genuinely national) and not state courts ruling on major policy
  // matters (which wouldn't match the narrow-outcome half of the pattern).
  /\b(Jharkhand|Bengal|West Bengal|Karnataka|Chhattisgarh|Ladakh|Madhya Pradesh|\bMP\b|Punjab|Gujarat|Kerala|Tamil Nadu|Rajasthan|Bihar|Odisha|Telangana|Andhra Pradesh|Maharashtra|Uttar Pradesh|\bUP\b|Haryana|Jammu)\s+(High Court|court)\b.{0,60}\b(rules?|stays?|grants?|rejects?|orders?|summons?|clean chit|maintenance|bail)\b/i,
  // NEW: hyperlocal "court orders compensation" human-interest (found
  // repeatedly in the same sample -- narrow individual payouts, not news
  // of national significance)
  /court orders?.{0,40}(to )?pay (Rs\.?|₹)\s?[\d,]+/i,
  /wins? (Rs\.?|₹)\s?[\d,]+ (payout|compensation)/i,

  // NEW: celebrity/entertainment personal-life gossip (weddings, romance,
  // relationship reveals) -- not news, found in the same sample
  /\bties the knot\b/i,
  /\bfianc[ée]\b/i,
  /\bintroduces (her|his) (fiance|fiancé|boyfriend|girlfriend|partner)\b/i,
  /\bcalls (her|his) .{0,30}(problematic|flawed|toxic)\b/i,

  // NEW: generic lifestyle/beauty/diet clickbait, not tied to any actual
  // news event -- found in the same sample
  /\blatest beauty trend\b/i,
  /\bdetailed recipe inside\b/i,
  /\bhigh-protein.{0,20}breakfast\b/i,

  // NEW: live-blog / rolling-digest formats -- these are aggregator posts
  // that get repeatedly republished throughout the day, not discrete news
  // stories, and don't fit a single-headline feed well
  /\bLive Updates?,/i,
  /\bDaily Catch-?Up\b/i,
  /News Live:/i,
  // NEW: found via a live data audit (2026-07-24) -- these titles were each
  // appearing 3-6+ times in the DB under generic, non-substantive titles,
  // not genuinely distinct articles:
  /^Front and Back Page$/i, // newspaper cover-image caption, not an article (PG source)
  /headline news - [\w\s]+$/i, // generic feed/index title (e.g. "Taiwan headline news - Focus Taiwan"), not a specific story
  /^sign up for (the |our )?.{0,40}newsletter\b/i, // newsletter subscription CTA parsed as an article (e.g. "Sign up for the Feast newsletter: our free Guardian food email")
  /\bA roundup of the latest news on (Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)\b/i, // recurring daily-digest format
  /:\s*latest developments$/i, // rolling live-blog update title, not a discrete article

  // NEW (2026-08-15): recurring "what's on" local-events listicles, found
  // via live audit on the Google News country-fallback path (e.g. "What's
  // On in Greater Recife This Weekend: Forró, Circus and Ciranda" -
  // riotimesonline.com/BR; "What's on in Malta and Gozo this week: August
  // 8 to 15, 2026" - timesofmalta.com/MT). Recurring weekly format, not a
  // discrete news story -- same category as the Daily Catch-Up/Live
  // Updates rolling-digest patterns above. Anchored to title start since
  // this is specifically a headline-framing pattern, not a general phrase
  // that could appear mid-sentence in real news.
  /^what.s on in .{0,60}this (weekend|week)\b/i,
  // NEW (2026-08-15): "Countries that share/celebrate/mark [holiday]"
  // listicle framing, found via live audit (e.g. "Countries that share
  // India's Independence Day: South Korea, Bahrain and more mark August
  // 15 - CNBC TV18", tagged BH/World -- a generic holiday-trivia roundup,
  // not news specific to Bahrain or any single country).
  /^countries that (share|celebrate|mark)\b/i,

  // NEW (2026-12-15): sponsored / affiliate content found via live audit --
  // online-casino promo pieces published by small outlets (businessbhutan.bt/BT:
  // "Spinrise Online Casino in Australia", "1Win Online Casino India"; PA: "Bank
  // Cards vs USDT in Online Casinos") and "gift guide" product roundups.
  // Anchored to promotional phrasing so real news about casinos (e.g. a court
  // ruling on casino debt) still passes.
  /\bonline casinos?\b/i,
  /\b(casino|betting) (bonus|bonuses|payment methods|sites?|apps?)\b/i,
  /\bcrypto casinos?\b/i,
  /\bgift guide\b/i,
  // 2026-12-25: broadcast listings ("How to Watch ...", "... - FloHockey")
  /^(how to )?watch\b.* - (fubo|flohockey|flowrestling|maxpreps)$/i,
  /\bhow to watch\b.* - (fubo|flohockey|flowrestling|maxpreps)$/i,
  / - (flohockey|flowrestling|maxpreps)$/i,
  /\b(advertorial|sponsored (content|post)|paid partnership)\b/i,
];

// Specific domains known to be content farms, press-release wires, or
// non-news sites that keep showing up mis-tagged as news by the APIs above.
const BLOCKED_SOURCE_DOMAINS = [
  'github.com',
  'dev.to', // developer tutorial/blogging platform, same category as github.com -- never news
  'bevcanna.com', // cannabis beverage company site returning unrelated syndicated content (confirmed: Vietnamese-language sports posts)
  'seekingalpha.com', // investment/stock analysis blog, not journalism
  'legacy.com',
  'openpr.com',
  'chinanationalnews.com',
  'pekingpress.com',
  'shanghaisun.com',
  'beijingbulletin.com',
  'bignewsnetwork.com',
  'tickerreport.com',
  'dailypolitical.com',
  // NEW: Reddit threads getting ingested as if they were news articles
  'reddit.com',
  'old.reddit.com',
  // NEW: found in Portugal's first real run (2026-07-13). 247wallst.com is a
  // personal-finance content-farm (surfaced a generic "retire to Portugal on
  // $2,600/month" clickbait piece -- not news, domestic or international).
  // flipboard.com is a reader/aggregator app, not a primary source -- it
  // re-syndicated a WCVB local-news story under "flipboard.com" as if it
  // were its own outlet, producing a near-duplicate of the real wcvb.com
  // story under a different title (see normalizeTitle fix below for the
  // general version of this problem).
  '247wallst.com',
  'flipboard.com',
  // NEW: found scanning the 43-country batch's first real data (2026-07-17).
  // aol.com is a mixed content portal -- some legit wire-sourced news, but
  // also pure consumer listicles ("15 Must-Have Five Below Candies") and
  // lifestyle real-estate features, too inconsistent to keep. travelgeekery.com
  // and upgradedpoints.com are pure travel/points blogs, not news.
  // unitedinfocus.com is a Man Utd fan site that showed the same "sports
  // team travels through a country" false-positive pattern seen before with
  // Portugal/Celtic FC -- named the host country only incidentally.
  'aol.com',
  'travelgeekery.com',
  'upgradedpoints.com',
  'unitedinfocus.com',
  // NEW: found scanning the 43-country batch's second wave of data
  // (2026-07-17). news.google.com is a redirect/aggregator domain, not a
  // real publisher -- the underlying articles are legitimate, but we can't
  // reliably resolve the true source without following redirects (not done
  // here), so the source label itself is misleading either way. roadandtrack.com
  // showed the same "sports event held in country X" mistagging pattern as
  // Portugal/Celtic FC and Finland/Man Utd caught earlier -- an F1 Hungarian
  // Grand Prix story tagged as Hungary news.
  'news.google.com',
  'roadandtrack.com',
];

// International/pan-regional wire services (Reuters, France24, Euronews,
// AfricaNews, MENAFN, Channel News Asia, Al-Monitor) are intentionally NOT
// blocked. They're legitimate journalism -- they just aren't native to any
// single country, so country-specific filters will occasionally surface one
// with no real connection to the requested country (e.g. a Reuters story
// showing up under a "Turkey" filter). Accepted tradeoff: keep the real
// international coverage rather than lose it to fix country-purity. The
// actual fix, if this becomes a problem, is the planned national-outlet
// allowlist (Stage 1), not a wire-service blocklist.
function isBlockedSource(source) {
  if (!source) return false;
  const normalized = source.toLowerCase();
  return BLOCKED_SOURCE_DOMAINS.some((domain) => normalized.includes(domain));
}

// Sports coverage from these APIs skews heavily toward minor/local sports news.
// Rather than blocking specific junk, this allowlists major leagues/tournaments —
// a Sports-tagged article must mention one of these to be kept. This is a real
// tradeoff: it will occasionally cut a legitimate major story that happens not
// to use one of these terms, and it can't catch every major event by design.
const MAJOR_SPORTS_PATTERNS = [
  /\bNFL\b/i, /\bNBA\b/i, /\bMLB\b/i, /\bNHL\b/i, /\bMLS\b/i,
  /premier league/i, /la liga/i, /serie a/i, /bundesliga/i, /ligue 1/i,
  /champions league/i, /europa league/i, /\bFA cup\b/i,
  /copa am[ée]rica/i, /copa libertadores/i,
  /\bIPL\b/i, /\bICC\b/i, /\bT20\b/i, /\bASHES\b/i,
  /six nations/i, /rugby world cup/i, /super rugby/i,
  /wimbledon/i, /french open/i, /australian open/i, /\bATP\b/i, /\bWTA\b/i, /grand slam/i,
  /\bmasters\b/i, /\bPGA\b/i, /ryder cup/i,
  /formula (1|one)\b/i, /\bF1\b/i, /motogp/i, /\bNASCAR\b/i,
  /\bUFC\b/i, /world title/i, /heavyweight/i,
  /\bolympics?\b/i, /paralympics/i, /commonwealth games/i,
  /world cup/i, /\bFIFA\b/i, /\bUEFA\b/i, /\bCONMEBOL\b/i, /\bAFCON\b/i,
  /national team/i, /world championships?/i, /super bowl/i, /stanley cup/i, /world series/i,
];

function isObscureSports(row) {
  if (row.topic !== 'Sports') return false;
  return !MAJOR_SPORTS_PATTERNS.some((pattern) => pattern.test(row.title));
}

// NOTE: there used to be a WIRE_SERVICE_DOMAINS list and isWireService()
// special-case here. Both were removed once the relevance-check fallback
// below was generalized to apply to ANY source not on a country's allowlist
// -- wires never appear on a country allowlist anyway, so they were always
// going to hit that same relevance-check path. No special-casing needed
// anymore; this is a simplification, not a behavior change for wire content.

// Major national outlets per country. A country-tagged article whose source
// domain isn't in its list (and isn't a wire service above) gets filtered as
// too-obscure/off-topic for that country -- this is the real fix for
// "national news only": pattern-matching titles can't tell hyperlocal from
// national, but a known-outlets list can.
// NOTE: this is necessarily incomplete -- built from what's actually
// appearing in the data plus general knowledge, not exhaustive research into
// every regional/minority-language outlet per country. Expect to add entries
// over time rather than treating this as final.
const ALLOWLIST_BY_COUNTRY = {
  AR: ['batimes.com.ar', 'clarin.com', 'lanacion.com.ar', 'infobae.com', 'canal26.com', 'buenosairesherald.com'],
  AU: ['smh.com.au', 'theage.com.au', 'abc.net.au', 'news.com.au', 'theaustralian.com.au', 'heraldsun.com.au', '7news.com.au', '9news.com.au', 'thewest.com.au', 'perthnow.com.au', 'ntnews.com.au', 'drive.com.au', 'sbs.com.au'],
  BD: ['thedailystar.net', 'dhakatribune.com', 'tbsnews.net', 'prothomalo.com', 'daily-sun.com'],
  BR: ['g1.globo.com', 'folha.uol.com.br', 'estadao.com.br', 'riotimesonline.com'],
  CA: ['cbc.ca', 'ctvnews.ca', 'globalnews.ca', 'theglobeandmail.com', 'nationalpost.com', 'thestar.com'],
  CD: ['radiookapi.net', 'actualite.cd', 'congoplanet.com'],
  CN: ['xinhuanet.com', 'chinadaily.com.cn', 'cgtn.com', 'scmp.com', 'globaltimes.cn', 'ecns.cn', 'caixinglobal.com', 'sixthtone.com'],
  CO: ['elespectador.com', 'eltiempo.com', 'semana.com', 'vanguardia.com', 'colombiareports.com'],
  DE: ['dw.com', 'spiegel.de', 'faz.net', 'sueddeutsche.de', 'thelocal.de', 'zeit.de', 'tagesschau.de'],
  EG: ['egypttoday.com', 'egyptindependent.com', 'ahram.org.eg', 'dailynewsegypt.com'],
  ES: ['elpais.com', 'elmundo.es', 'abc.es', 'thelocal.es'],
  ET: ['ena.et', 'thereporterethiopia.com', 'addisstandard.com', 'ethiopianreporter.com', 'capitalethiopia.com'],
  FR: ['lefigaro.fr', 'lemonde.fr', 'francetvinfo.fr', 'thelocal.fr', 'leparisien.fr', 'lesechos.fr'],
  GB: ['bbc.co.uk', 'theguardian.com', 'thetimes.co.uk', 'telegraph.co.uk', 'independent.co.uk', 'skynews.com', 'itv.com'],
  ID: ['thejakartapost.com', 'tempo.co', 'kompas.com', 'antaranews.com', 'jakartaglobe.id', 'thebalitimes.com'],
  IN: ['timesofindia.indiatimes.com', 'hindustantimes.com', 'ndtv.com', 'thehindu.com', 'indianexpress.com', 'news18.com', 'moneycontrol.com'],
  IR: ['en.irna.ir', 'mehrnews.com', 'presstv.ir', 'tehrantimes.com', 'irna.ir', 'khabaronline.ir'],
  IT: ['ansa.it', 'corriere.it', 'repubblica.it', 'tgcom24.mediaset.it', 'ilsole24ore.com'],
  JP: ['japantimes.co.jp', 'japantoday.com', 'asahi.com', 'mainichi.jp', 'nhk.or.jp', 'kyodonews.net'],
  KE: ['nation.africa', 'standardmedia.co.ke', 'capitalfm.co.ke', 'capitalfm.africa', 'citizen.digital', 'the-star.co.ke', 'kbc.co.ke', 'k24.digital', 'peopledaily.digital'],
  MX: ['eluniversal.com.mx', 'milenio.com', 'jornada.com.mx', 'mexiconewsdaily.com', 'elsoldemexico.com.mx'],
  NG: ['vanguardngr.com', 'punchng.com', 'thenationonlineng.net', 'premiumtimesng.com', 'dailypost.ng', 'businessday.ng', 'legit.ng', 'dailytrust.com', 'newtelegraphng.com'],
  PH: ['inquirer.net', 'philstar.com', 'manilatimes.net', 'rappler.com', 'gmanetwork.com', 'abs-cbn.com', 'sunstar.com.ph', 'mb.com.ph', 'tribune.net.ph', 'bworldonline.com'],
  PK: ['dawn.com', 'thenews.com.pk', 'tribune.com.pk', 'geo.tv', 'arynews.tv', 'dunyanews.tv', 'pakobserver.net', 'dailytimes.com.pk', 'brecorder.com', 'nation.com.pk'],
  RU: ['rt.com', 'themoscowtimes.com', 'interfax.com'],
  TR: ['aa.com.tr', 'dailysabah.com', 'hurriyetdailynews.com', 'trtworld.com', 'birgun.net'],
  TZ: ['thecitizen.co.tz', 'dailynews.co.tz', 'ippmedia.com', 'tanzaniatimes.net'],
  US: ['usatoday.com', 'nypost.com', 'nytimes.com', 'washingtonpost.com', 'cnn.com', 'apnews.com', 'npr.org', 'foxnews.com'],
  VN: ['vietnamnews.vn', 'vietnamplus.vn', 'tuoitrenews.vn', 'vnexpress.net', 'sggpnews.org.vn'],
  ZA: ['iol.co.za', 'timeslive.co.za', 'news24.com', 'sabcnews.com', 'ewn.co.za', 'citizen.co.za', 'sowetanlive.co.za', 'dailymaverick.co.za'],
  // -- Stage 2 batch (added together, cross-checked against the English-only
  // constraint -- several of these countries' actual major domestic press
  // isn't English, so these are deliberately the English-language outlets,
  // not necessarily the single biggest paper in the country. Expect thinner
  // volume from CL/PE/KR/TH/PL/MA as a direct consequence, not a new bug.
  KR: ['koreaherald.com', 'koreatimes.co.kr', 'yna.co.kr', 'koreajoongangdaily.joins.com', 'english.hani.co.kr', 'businesskorea.co.kr', 'koreaittimes.com'],
  SA: ['arabnews.com', 'saudigazette.com.sa', 'spa.gov.sa'],
  AE: ['thenationalnews.com', 'gulfnews.com', 'khaleejtimes.com', 'wam.ae', 'emirates247.com'],
  TH: ['bangkokpost.com', 'nationthailand.com', 'thaipbsworld.com', 'thephuketnews.com'],
  MY: ['thestar.com.my', 'nst.com.my', 'malaymail.com', 'freemalaysiatoday.com', 'malaysiakini.com'],
  SG: ['straitstimes.com', 'todayonline.com', 'businesstimes.com.sg', 'theindependent.sg', 'tnp.sg'],
  PL: ['thefirstnews.com', 'notesfrompoland.com', 'polandin.com', 'poland-today.pl', 'wbj.pl', 'tvpworld.com'],
  UA: ['kyivindependent.com', 'kyivpost.com', 'pravda.com.ua', 'euromaidanpress.com', 'nv.ua'],
  NL: ['nltimes.nl', 'dutchnews.nl'],
  IE: ['thejournal.ie', 'independent.ie'],
  IL: ['jpost.com'],
  RO: ['biziday.ro'],
  FI: ['yle.fi'],
  BZ: ['amandala.com.bz'],
  CY: ['in-cyprus.philenews.com', 'sigmalive.com'],
  SE: ['thelocal.se', 'sverigesradio.se'],
  GH: ['myjoyonline.com', 'graphic.com.gh', 'citinewsroom.com', 'ghanaweb.com', 'newsghana.com.gh'],
  MA: ['moroccoworldnews.com', 'mapnews.ma'],
  CL: ['santiagotimes.cl', 'biobiochile.cl'],
  PE: ['perureports.com', 'andina.pe', 'peruviantimes.com'],
  NZ: ['nzherald.co.nz', 'stuff.co.nz', 'rnz.co.nz'],
  // -- RSS-only single-country outlets added this session. Necessary
  // because a domestic outlet's headlines naturally don't always name the
  // country (implied for local readers) -- confirmed via Nepal, where
  // 100% of onlinekhabar.com's content was filtered as not_relevant until
  // this was added. Same gap almost certainly affects LK/FJ/UG/PG/GR/ZW,
  // they just hadn't shown it yet (some were still 403-blocked).
  LK: ['dailymirror.lk', 'nation.lk'],
  FJ: ['fbcnews.com.fj'],
  UG: ['monitor.co.ug'],
  PG: ['postcourier.com.pg'],
  NP: ['onlinekhabar.com', 'thehimalayantimes.com'],
  GR: ['thenationalherald.com', 'ekathimerini.com', 'greekreporter.com'],
  ZW: ['herald.co.zw', 'newsday.co.zw', 'zimlive.com', 'fingaz.co.zw', 'zwnews.com'],
  JM: ['jamaica-star.com', 'jamaica-gleaner.com'],
  JO: ['jordannews.jo', 'jordantimes.com', 'ammonnews.net'],
  QA: ['dohanews.co', 'thepeninsulaqatar.com', 'gulf-times.com'],
  // NEW (2026-07-28): found while diagnosing the "thin/never-worked" list --
  // these four already had a dedicated national outlet feeding via RSS
  // (ingest-rss.js FEED_URLS_BY_COUNTRY), but were never added here, so
  // every one of their own articles had to pass mentionsCountry() on top of
  // coming from an admittedly single-country outlet. Confirmed via two
  // consecutive real runs: total-montenegro-news.com alone was losing 18/50
  // items per run to not_relevant_to_country despite being Montenegro's own
  // English-language outlet by name.
  BB: ['barbadostoday.bb'],
  BS: ['ewnews.com', 'bahamaspress.com'],
  VC: ['iwnsvg.com'],
  ME: ['total-montenegro-news.com'],
  // NEW (2026-07-28): countries with zero prior allowlist entry, found while
  // closing out the "thin countries" list. thelocal.no follows the same
  // TheLocal-network pattern already trusted for DE/ES/FR/SE.
  IQ: ['iraqinews.com'],
  NO: ['thelocal.no'],
  PS: ['palestinechronicle.com'],
  // NEW (2026-07-28): found while closing out the "never-covered" list.
  // praguemonitor.com was losing 17/30 items to not_relevant_to_country
  // despite being a real, dedicated English-language Czech outlet -- same
  // root cause as the BB/BS/VC/ME fixes. TM/MN added defensively even
  // though their feeds are currently failing to fetch for unrelated reasons
  // (cert error / timeout) -- costs nothing now, ready the moment those
  // get fixed.
  CZ: ['praguemonitor.com'],
  TM: ['hronikatm.com', 'turkmenistanlive.com', 'turkmen.news'],
  MN: ['montsame.mn'],
  WS: ['samoaobserver.ws'],
  CM: ['journalducameroun.com'],
  DO: ['dominicantoday.com'],
  AF: ['tolonews.com'],
  LB: ['naharnet.com'],
  BI: ['iwacu-burundi.org'],
  BF: ['fasonews.info'],
  AL: ['tiranatimes.com'],
  BE: ['thebulletin.be'],
  KW: ['arabtimesonline.com'],
  MU: ['mauritiustimes.com'],
  DZ: ['al24news.com'],
  ER: ['eritreadaily.net'],
  TO: ['kanivatonga.co.nz'],
  SB: ['theislandsun.com.sb'],
  LA: ['vientianetimes.org.la'],
  UZ: ['tashkenttimes.uz'],
  BT: ['dailybhutan.com', 'businessbhutan.bt'],
  TT: ['cnc3.co.tt'],
  SL: ['thesierraleonetelegraph.com'],
  SD: ['dabangasudan.org'],
  HT: ['haitiantimes.com', 'haitilibre.com'],
  VE: ['caracaschronicles.com', 'eldiario.com'],
  AT: ['thelocal.at'],
  BW: ['thevoicebw.com', 'sundaystandard.info', 'guardiansun.co.bw'],
  LS: ['lestimes.com', 'thereporter.co.ls'],
  MT: ['timesofmalta.com', 'maltatoday.com.mt', 'independent.com.mt'],
  TJ: ['asiaplustj.info'],
  FM: ['micronesiatoday.com'],
  MH: ['marshallislandsjournal.com'],
  PW: ['islandtimes.org'],
  NR: ['advancenauru.com'],
};

// Built from the real countries.json at runtime, not hardcoded, so it can't
// drift out of sync with the actual country list.
const COUNTRY_NAME_BY_CODE = Object.fromEntries(countries.map((c) => [c.code, c.name]));

// A handful of countries whose demonym/common short form doesn't just fall
// out of the country name (e.g. "South Africa" -> "South African"). Extend
// this list as needed rather than treating it as exhaustive.
const COUNTRY_MENTION_ALIASES = {
  US: ['united states', 'u.s.', 'usa', 'american', 'washington'],
  GB: ['united kingdom', 'britain', 'british', 'uk', 'london'],
  ZA: ['south african', 'johannesburg', 'pretoria', 'cape town'],
  PH: ['filipino', 'philippine', 'manila'],
  KE: ['kenyan', 'nairobi'],
  NG: ['nigerian', 'lagos'],
  EG: ['egyptian', 'cairo'],
  TR: ['turkish', 'türkiye', 'istanbul', 'ankara'],
  RU: ['russian', 'moscow', 'kremlin'],
  CN: ['chinese', 'beijing', 'shanghai'],
  IN: ['indian', 'delhi', 'mumbai'],
  ID: ['indonesian', 'jakarta'],
  PK: ['pakistani', 'islamabad', 'karachi'],
  BD: ['bangladeshi', 'dhaka'],
  VN: ['vietnamese', 'hanoi'],
  JP: ['japanese', 'tokyo'],
  IR: ['iranian', 'tehran'],
  IT: ['italian', 'rome'],
  FR: ['french', 'paris'],
  DE: ['german', 'berlin'],
  ES: ['spanish', 'madrid'],
  MX: ['mexican', 'mexico city'],
  BR: ['brazilian', 'rio de janeiro', 'brasilia'],
  AR: ['argentine', 'argentinian', 'buenos aires'],
  CO: ['colombian', 'bogota', 'bogotá'],
  AU: ['australian', 'sydney', 'canberra'],
  CA: ['canadian', 'ottawa', 'toronto'],
  CD: ['congolese', 'kinshasa'],
  ET: ['ethiopian', 'addis ababa'],
  TZ: ['tanzanian', 'dar es salaam'],
  KR: ['south korean', 'korean', 'seoul'],
  SA: ['saudi', 'riyadh'],
  AE: ['emirati', 'dubai', 'abu dhabi'],
  TH: ['thai', 'bangkok'],
  MY: ['malaysian', 'kuala lumpur', 'johor', 'penang', 'melaka', 'malacca', 'selangor', 'perak', 'kedah', 'kelantan', 'terengganu', 'pahang', 'negeri sembilan', 'sabah', 'sarawak', 'perlis', 'putrajaya', 'dewan rakyat', 'dewan negara', 'petronas', 'ringgit'],
  SG: ['singaporean'],
  PL: ['polish', 'warsaw'],
  UA: ['ukrainian', 'kyiv', 'kiev'],
  NL: ['dutch', 'amsterdam'],
  SE: ['swedish', 'stockholm'],
  GH: ['ghanaian', 'accra'],
  MA: ['moroccan', 'rabat', 'casablanca'],
  CL: ['chilean', 'santiago'],
  PE: ['peruvian', 'lima'],
  NZ: ['new zealand', 'kiwi', 'wellington', 'auckland'],
  // NEW (2026-07-28): added while diagnosing the AllAfrica-Francophone
  // cluster and related stalled countries -- these had ZERO aliases beyond
  // the exact countries.json name, which is a real, confirmed bug for CI
  // specifically: AllAfrica's Cote d'Ivoire feed prefixes every headline
  // "Cote d'Ivoire: ..." but countries.json's name is "Ivory Coast", so the
  // relevance check was failing on the country's own already-tagged content.
  CI: ["cote d'ivoire", 'côte d\'ivoire', 'ivorian', 'abidjan'],
  SN: ['senegalese', 'dakar'],
  ML: ['malian', 'bamako'],
  BF: ['burkinabe', 'burkinabé', 'ouagadougou'],
  CF: ['central african republic', 'car', 'bangui'],
  ST: ['sao tome', 'são tomé', 'principe', 'príncipe'],
  GW: ['bissau-guinean', 'bissau'],
  GQ: ['equatorial guinean', 'equatoguinean', 'malabo'],
  BI: ['burundian', 'bujumbura', 'gitega'],
  MR: ['mauritanian', 'nouakchott'],
  GN: ['guinean', 'conakry'],
  GA: ['gabonese', 'libreville'],
  BJ: ['beninese', 'porto-novo', 'cotonou'],
  MG: ['malagasy', 'antananarivo'],
  TN: ['tunisian', 'tunis'],
  UY: ['uruguayan', 'montevideo'],
  RS: ['serbian', 'belgrade'],
  // NEW (2026-07-28): added while doing a fresh pass on the never-worked
  // list -- 26 of 27 had zero aliases at all, same gap as the 14-cluster.
  BE: ['belgian', 'brussels'],
  BG: ['bulgarian', 'sofia'],
  BT: ['bhutanese', 'thimphu'],
  BW: ['botswanan', 'batswana', 'gaborone'],
  CG: ['congolese', 'brazzaville'],
  CV: ['cape verdean', 'cabo verdean', 'praia'],
  CZ: ['czech', 'prague'],
  DJ: ['djiboutian', 'djibouti city'],
  DZ: ['algerian', 'algiers'],
  ER: ['eritrean', 'asmara'],
  KM: ['comoran', 'comorian', 'moroni'],
  KW: ['kuwaiti'],
  LA: ['laotian', 'lao pdr', 'vientiane'],
  LT: ['lithuanian', 'vilnius'],
  ME: ['montenegrin', 'podgorica'],
  MN: ['mongolian', 'ulaanbaatar'],
  MT: ['maltese', 'valletta'],
  MU: ['mauritian', 'port louis'],
  MZ: ['mozambican', 'maputo'],
  SB: ['solomon islander', 'honiara'],
  TM: ['turkmen', 'ashgabat'],
  TO: ['tongan', "nuku'alofa"],
  TV: ['tuvaluan', 'funafuti'],
  UZ: ['uzbek', 'tashkent'],
  VU: ['ni-vanuatu', 'port vila'],
  WS: ['samoan', 'apia'],
  SL: ['sierra leonean', 'freetown'],
  IE: ['irish', 'dublin'],
  IL: ['israeli', 'jerusalem', 'tel aviv'],
  RO: ['romanian', 'bucharest'],
  FI: ['finnish', 'helsinki'],
  BZ: ['belizean', 'belmopan'],
  CY: ['cypriot', 'nicosia'],
  AM: ['armenian', 'yerevan'],
  SD: ['sudanese', 'khartoum'],
  ZW: ['zimbabwean', 'harare'],
  HT: ['haitian', 'port-au-prince'],
  VE: ['venezuelan', 'caracas'],
  AT: ['austrian', 'vienna'],
  JO: ['jordanian', 'amman'],
  LB: ['lebanese', 'beirut'],
  SR: ['surinamese', 'paramaribo'],
  LS: ['basotho', 'mosotho', 'maseru'],
  TJ: ['tajik', 'dushanbe'],
  FM: ['micronesian', 'palikir', 'pohnpei', 'chuuk', 'yap', 'kosrae'],
  NR: ['nauruan', 'naoero', 'yaren'],
  MH: ['marshallese', 'majuro'],
  PW: ['palauan', 'ngerulmud', 'koror'],
};

function escapeRegex(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

// Cache compiled regexes per alias/name string -- this runs against every
// article for every country candidate, so avoid rebuilding a RegExp from
// scratch on every single call.
const MENTION_REGEX_CACHE = new Map();
function mentionRegexFor(term) {
  let re = MENTION_REGEX_CACHE.get(term);
  if (!re) {
    // (?<!...)/(?!...) instead of \b: \b fails to anchor correctly right
    // after trailing punctuation (e.g. "u.s." followed by a space has no
    // \w/\W transition at the final period), so this checks directly that
    // the adjacent character isn't alphanumeric, which handles punctuation
    // in the term correctly either way.
    re = new RegExp(`(?<![a-z0-9])${escapeRegex(term)}(?![a-z0-9])`, 'i');
    MENTION_REGEX_CACHE.set(term, re);
  }
  return re;
}

// Country names that are also extremely common English personal
// names/surnames -- a plain substring match on these is genuinely
// ambiguous. Confirmed via live data: an Idaho shooting story ("...
// identified as 24-year-old Chad Williams...") got tagged as relevant to
// the country Chad purely because the shooter's first name matched.
// For these specific names only, additionally require the match isn't
// immediately followed by another capitalized word -- genuine country
// mentions ("Chad's government", "in Chad,", "Chad has experienced...")
// are essentially never directly followed by a second capitalized word,
// while "FirstName LastName" person references always are.
const AMBIGUOUS_PERSONAL_NAME_COUNTRIES = new Set(['Chad', 'Georgia', 'Jordan']);

// Country names that also collide with small US place names (a
// different collision type from the personal-name case above).
// Confirmed via live audit: "Brunswick County planning board approves
// 700+ homes near Bolivia - Cleveland 19 News" was tagged as the
// country Bolivia purely because a small NC town shares the name.
// "County" and "near [CapitalizedWord]" and US state abbreviations are
// strong signals this is US local news, not international news --
// genuine country mentions essentially never co-occur with these.
const AMBIGUOUS_US_PLACE_NAME_COUNTRIES = new Set(['Bolivia']);
const US_PLACE_SIGNAL = /\b(county|near\s+[A-Z]|,\s*(NC|SC|GA|NY|OH|PA|VA|WV|TN|KY|IN|IL|MI))\b/i;

function mentionsCountry(text, countryCode) {
  if (!text) return false;
  const name = COUNTRY_NAME_BY_CODE[countryCode];
  if (name && mentionRegexFor(name).test(text)) {
    if (AMBIGUOUS_PERSONAL_NAME_COUNTRIES.has(name)) {
      const asPersonName = new RegExp(`([A-Z][a-z]+\\s+)?${escapeRegex(name)}(\\s+[A-Z][a-z]+)?`).exec(text);
      const looksLikePersonName = asPersonName && (asPersonName[1] || asPersonName[2]);
      if (looksLikePersonName) {
        // Looks like "FirstName LastName" (e.g. "Chad Williams") or
        // "FirstName Surname" (e.g. "Michael Jordan") rather than a
        // genuine country reference -- don't let the plain name match
        // count on its own, but still fall through to check
        // aliases/demonyms below (a real Chad story would still say
        // "Chadian" or "N'Djamena" somewhere).
      } else {
        return true;
      }
    } else if (AMBIGUOUS_US_PLACE_NAME_COUNTRIES.has(name) && US_PLACE_SIGNAL.test(text)) {
      // Looks like US local news near a same-named small town rather
      // than a genuine country reference -- same fall-through-to-alias
      // pattern as above.
    } else {
      return true;
    }
  }
  const aliases = COUNTRY_MENTION_ALIASES[countryCode] || [];
  return aliases.some((alias) => mentionRegexFor(alias).test(text));
}

// A source is trusted as domestic for a country in one of two ways:
//
// 1. It's on that country's outlet allowlist -- established national media,
//    so its content is presumed relevant even if it never says the country's
//    name (a Ghanaian outlet covering a local cabinet reshuffle won't
//    necessarily say "Ghana" anywhere in the headline, and shouldn't have to).
//
// 2. It isn't on any allowlist -- a wire service, an unrecognized outlet, or
//    (critically) a country with NO allowlist built yet at all -- in which
//    case it has to prove relevance by actually mentioning the country
//    (name, demonym, or capital city).
//
// This used to only apply to wire services specifically, which meant any
// country without a manually-curated allowlist had NO outlet/relevance
// filtering at all -- just the generic junk patterns. That doesn't scale to
// 195 countries; it means every new country is "unsafe until someone
// manually curates it" via the log-reading process. Generalizing the
// relevance fallback to any non-allowlisted source makes every country safe
// by default from the moment it's added, curated or not -- the allowlist
// becomes a way to ALSO recall hyperlocal domestic content that doesn't
// self-reference the country, not the only thing standing between a country
// and total junk.
// ccTLDs that are extensively used worldwide for their letters/branding
// rather than their actual country -- trusting a domain match on these
// would flood articles from completely unrelated countries in (bit.ly is
// not Libyan, about.me is not Montenegrin). Kept as a short, static,
// one-time list rather than the alternative of manually curating outlet
// allowlists for 196 countries -- this is the scalability tradeoff this
// whole relevance system is built around.
const HIJACKED_CCTLDS = new Set([
  'ly', 'me', 'tv', 'io', 'co', 'fm', 'ai', 'gg', 'to', 'cc', 'ws', 'nu',
  'la', 'sh', 'im', 'gl', 'st', 'vc', 'cm', 'am',
]);

// Does the source domain's own TLD match the country being queried (e.g.
// "swissinfo.ch" for Switzerland, "today.rtl.lu" for Luxembourg)? This is a
// genuine, automatic relevance signal that scales to all 196 countries with
// zero manual curation -- unlike the allowlist, which only helps the
// handful of countries someone has actually sat down and researched.
// Real domestic outlets keep getting blocked purely because they haven't
// been manually allowlisted yet (confirmed via the blockedSources logging:
// swissinfo.ch, thelocal.ch, today.rtl.lu, english.pnn.ps were all
// incorrectly rejected in a single run before this existed) -- this closes
// that gap structurally instead of one domain at a time.
function domainMatchesCountryTld(source, countryCode) {
  if (!source) return false;
  const cctld = countryCode.toLowerCase();
  if (HIJACKED_CCTLDS.has(cctld)) return false;
  return source.toLowerCase().endsWith(`.${cctld}`);
}

// A handful of major international outlets publish genuine per-country
// editions via a ccTLD subdomain prefix rather than a ccTLD itself (e.g.
// "fr.investing.com" is Investing.com's real French edition, not a generic
// wire feed). Confirmed via blockedSources logging across five different
// countries in a single pass (ng./fr./br./pl./uk.investing.com all
// incorrectly rejected) -- a clean, recurring pattern from one specific
// publisher, not a one-off. Kept as a narrow, explicit base-domain list
// rather than a blanket "any subdomain matching a country code passes"
// rule, which would be far more false-positive-prone than the ccTLD check
// above (subdomains are arbitrary strings anyone can set, unlike TLDs).
const MULTI_COUNTRY_EDITION_BASES = ['investing.com'];

function domainMatchesCountryEdition(source, countryCode) {
  if (!source) return false;
  const cctld = countryCode.toLowerCase();
  if (HIJACKED_CCTLDS.has(cctld)) return false;
  const normalized = source.toLowerCase();
  return MULTI_COUNTRY_EDITION_BASES.some((base) => normalized === `${cctld}.${base}`);
}

function passesNationalRelevance(row) {
  if (!row.source) return false;
  const list = ALLOWLIST_BY_COUNTRY[row.country];
  if (list) {
    const normalized = row.source.toLowerCase();
    if (list.some((domain) => normalized.includes(domain))) return true;
  }
  if (domainMatchesCountryTld(row.source, row.country)) return true;
  if (domainMatchesCountryEdition(row.source, row.country)) return true;
  const text = `${row.title} ${row.description || ''} ${safeStringify(row._rawCategory || '')}`;
  return mentionsCountry(text, row.country);
}

function failsNationalAllowlist(row) {
  return !passesNationalRelevance(row);
}

// Defensive language filter. All three APIs are asked for language=en, but
// that request isn't reliably honored by every provider/source.
//
// CONFIRMED FAILURE MODE (this is why there are two separate checks below):
// diacritics alone are not sufficient. A live check of Colombia's feed found
// it was 100% Spanish-language articles, many with ZERO accented characters
// at all ("Venezuela en la mala", "Salvar patria desde Miami") -- Spanish
// doesn't require diacritics to exist, so a diacritic-only filter provably
// cannot catch it reliably. The stopword-frequency check below is the real
// fix for that. Vietnamese diacritics were also confirmed missing (found via
// Vietnamese-language sports content from a mis-tagged Canada source) and
// have been added to the script-range check.
function isNonEnglish(text) {
  if (!text) return false;
  // CJK, Arabic, Cyrillic, Hangul, Vietnamese, Devanagari (Hindi/Nepali),
  // Bengali, Thai, Sinhala, Myanmar, Khmer, Lao, Georgian, Armenian,
  // Amharic/Ethiopic, Tibetan -- all unambiguous, zero false-positive risk.
  // Expanded (2026-07-30) after a Nepali headline was found slipping
  // through live -- Devanagari wasn't covered at all, and auditing the rest
  // of the covered-country list found 10 more major scripts with the same
  // gap (Bangladesh, Sri Lanka, Thailand, Ethiopia, Georgia, Armenia, Laos,
  // Cambodia, Myanmar all have real coverage now and could hit this).
  // CJK, Arabic, Cyrillic, Hangul, Vietnamese, Devanagari (Hindi/Nepali),
  // Bengali, Thai, Sinhala, Myanmar, Khmer, Lao, Georgian, Armenian,
  // Amharic/Ethiopic, Tibetan. Proportion-based, not a single-character
  // trigger -- confirmed via live data (2026-08-02) that a single-match
  // trigger here collapsed Nepal from 328 articles to 1: genuine
  // English-language Nepal content apparently includes occasional
  // Devanagari (bylines, names, short quotes), and every single article
  // containing even one such character was being discarded whole. Same
  // class of mistake already caught and fixed for the diacritic check
  // below, just missed here when these ranges were added. Tested: genuine
  // English articles with an embedded native-script name or quote sit at
  // 11-13% non-Latin characters; genuine mixed-language content hits 30%+;
  // pure non-English text is 80%+. 25% cleanly separates these.
  // Greek added (2026-08-03) after a live spot-check found a fully
  // Greek-language article (sigmalive.com, Cyprus) passing through
  // completely undetected -- same class of gap as the Nepali/Devanagari
  // miss above, the script was simply never added to this list.
  const scriptMatches = text.match(/[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af\u0600-\u06FF\u0400-\u04FF\u1EA0-\u1EF9\u0900-\u097F\u0980-\u09FF\u0E00-\u0E7F\u0D80-\u0DFF\u1000-\u109F\u1780-\u17FF\u0E80-\u0EFF\u10A0-\u10FF\u0530-\u058F\u1200-\u137F\u0F00-\u0FFF\u0370-\u03FF\u1F00-\u1FFF]/g);
  if (scriptMatches && scriptMatches.length / text.length >= 0.25) return true;
  // Diacritics/punctuation common in Spanish/Portuguese/French. A low
  // threshold isn't enough -- confirmed via a real run (2026-07-29) that a
  // threshold of 1 punished Buenos Aires Times (Argentina's only
  // English-language newspaper) at 98/100 items, and testing showed even a
  // threshold of 2 still misflagged genuine English sentences mentioning
  // 2-3 Spanish-named people/places (very common in Argentina/Brazil
  // coverage, e.g. "Alberto Fernández and José Contreras discussed the
  // Córdoba summit" -- all English, 3 diacritics). 4 correctly passes every
  // realistic English test case while still catching genuine Spanish/
  // Portuguese text, which carries diacritics throughout, not just on 2-3
  // proper nouns.
  // Italian added (2026-08-04) after a live data audit found ansa.it alone
  // had 55+ genuinely Italian articles slipping through completely
  // undetected -- Italian was never added to either the diacritic or
  // stopword check below, despite ansa.it and it.investing.com being
  // real, substantial Italian-language sources. Diacritics: è ò ì added
  // alongside the existing set (à and ù were already covered).
  // ù added (2026-08-04) after a live audit found a genuine Italian title
  // ("...mai più senza...") slipping through with zero diacritic matches --
  // this diacritic list only had ú (acute) and was missing ù (grave),
  // which "più" and other common Italian words use.
  const diacriticMatches = text.match(/[áéíóúùñüãõçàâêîôûèòì¿¡]/gi);
  if (diacriticMatches && diacriticMatches.length >= 4) return true;
  // Frequency-based check: common Spanish/Portuguese/French/Italian function
  // words as whole words. A single incidental match (e.g. "la Liga" in
  // English sports writing) isn't enough to flag -- requires 2+
  // distinct-position matches, which genuine foreign-language sentences
  // have in abundance and genuine English essentially never does by
  // coincidence. Italian stopwords added 2026-08-04, tested against real
  // Italian samples, real English wire content from the same mixed
  // source (ansa.it), and English headlines mentioning Italy/Italian
  // names/teams (Juventus, Meloni, Vatican) to confirm no false positives.
  // Malay added (2026-08-08) after a live audit found freemalaysiatoday.com
  // had 64 genuinely Malay-language articles slipping through undetected
  // -- Malay uses plain Latin script with no distinguishing diacritics,
  // so only the stopword-frequency mechanism can catch it (the diacritic
  // check above doesn't apply). Tested against the "dan" name-collision
  // risk (also a common English first name) and a "Kata Beach" place-name
  // edge case before shipping -- both correctly stay eligible.
  const stopwordMatches = text.match(/\b(de|la|el|en|que|los|las|una|uno|por|con|del|es|son|su|al|para|como|más|pero|sus|desde|hasta|sobre|entre|sin|muy|también|esta|este|fue|hay|da|do|não|uma|com|dos|das|se|são|où|les|des|une|dans|est|sont|pas|il|di|che|non|per|gli|dei|alla|questo|questa|della|nel|più|anche|delle|sono|mai|già|senza|poi|quando|sempre|ancora|dopo|prima|tutto|molto|loro|dove|yang|dan|dengan|untuk|akan|telah|adalah|kepada|dari|kerana|tidak|juga|atau|boleh|sudah|mereka|beliau|menteri|kerajaan|negara|kata|kini|semua|hanya|keluar|sertai|masih|bagi|jika|ketika|sebagai|seperti|antara|bahawa|selepas|sebelum|orang|maut|pemimpin|cabar|dibincang)\b/gi);
  if (stopwordMatches && stopwordMatches.length >= 2) return true;
  return false;
}

// Press-release/wire-syndication markers. These show up in the description's
// dateline even when the article ran on an otherwise-legitimate allowlisted
// outlet (e.g. a GlobeNewswire furniture press release syndicated onto
// manilatimes.net) -- outlet allowlisting alone can't catch this, since the
// outlet itself is real. Checked against both title and description.
const PR_WIRE_MARKERS = [
  /\(MENAFN\s*-\s*[^)]+\)/i, // MENAFN's dateline format varies by syndication partner -- catch the pattern generically, not specific partner names
  /\/PRNewswire\//i,
  /\(GLOBE ?NEWSWIRE\)/i,
  /\(PR ?NEWSWIRE\)/i,
  /\(BUSINESS ?WIRE\)/i,
];

function isPrWireContent(row) {
  const text = `${row.title} ${row.description || ''}`;
  return PR_WIRE_MARKERS.some((pattern) => pattern.test(text));
}

// Returns the specific reason a row was filtered, or null if it's not junk.
// Checks run in the same order as before -- this is a pure refactor for
// diagnosability, not a behavior change. Added after finding that "N filtered
// out" counts alone weren't enough to diagnose why entire countries (e.g.
// Ghana: 20/20 filtered) were coming back empty -- without knowing WHICH
// check caught them, every fix attempt was a guess.
// Confirmed via a live data audit: 32 articles in the DB were published
// more than 5 years ago (one from 2019), including a 10-article cluster
// from dailysabah.com all dated the same day in Feb 2020 and a 6-article
// cluster from total-montenegro-news.com dated Oct-Nov 2020 -- real
// historical articles, but clearly not "latest news" by the time they were
// ingested. Most likely cause: a feed briefly served archival/"most read"
// content instead of true latest items. There was no guard against this at
// all before -- any published_at, however old, was accepted as-is. 60 days
// is a generous cutoff (this is a live news aggregator refreshed every 3
// hours, not an archive) that still comfortably allows for feeds with
// delayed/backdated publish timestamps.
const MAX_ARTICLE_AGE_DAYS = 7; // matches 7-day retention (trim_stale_articles). Was 14, which re-ingested ~400 rows/day that the nightly trim then deleted.

function isStale(publishedAt) {
  if (!publishedAt) return false; // missing date isn't this check's problem
  const ageMs = Date.now() - new Date(publishedAt).getTime();
  return ageMs > MAX_ARTICLE_AGE_DAYS * 24 * 60 * 60 * 1000;
}

// SPAM FILTER (2026-10-03): news.google.com was returning hijacked-page
// "LIVE STREAM FREE" football spam (titles written in Unicode math/fullwidth
// "fancy" letters, e.g. czechinvest.gov.cz pages). 770 rows found across 35
// countries, ~58/day still arriving. Real news titles never use these blocks.
const FANCY_UNICODE_RE = /[\u{1D400}-\u{1D7FF}\u{FF21}-\u{FF3A}\u{FF41}-\u{FF5A}]/u;
const STREAM_SPAM_RE = /(\[[^\]]{0,12}live\s*-?\s*streams?[^\]]*\]|live\s*@\s*streams?|free\s+live\s+streams?|live\s+free\s+streams?|streams?\s+free\s+online|watch\s+live\s+free)/i;
function isStreamSpam(title) {
  return FANCY_UNICODE_RE.test(title) || STREAM_SPAM_RE.test(title);
}

// 2026-12-25: businessbhutan.bt publishes gambling SEO pages in many languages,
// which the English-only patterns miss. Scoped to that source so real casino or
// payments news from other outlets still passes.
const BHUTAN_GAMBLING_SPAM = /(casino|kasino|kasiino|kasyn|pokies|betting|wettanbieter|wetten|buchmacher|gokken|gokkast|cruks|oasis|lugas|rofus|spelpaus|melbet|dynabet|1xbet|instasino|vegashero|robocat|zimpler|trustly|skrill|revolut|paypal|payid|bonus|free spins|slot)/i;

function getJunkReason(row) {
  if (!row.title) return 'missing_title';
  if (isStreamSpam(row.title)) return 'stream_spam';
  if (row.source === 'businessbhutan.bt' && BHUTAN_GAMBLING_SPAM.test(row.title)) return 'gambling_spam';
  if (isBlockedSource(row.source)) return 'blocked_source';
  if (isObscureSports(row)) return 'obscure_sports';
  if (failsNationalAllowlist(row)) return 'not_relevant_to_country';
  if (isNonEnglish(row.title) || isNonEnglish(row.description)) return 'non_english';
  if (isPrWireContent(row)) return 'pr_wire_content';
  if (hasExcludedCategory(row._rawCategory, row.source)) return 'excluded_category';
  if (isStale(row.published_at)) return 'stale_published_date';
  if (JUNK_PATTERNS.some((pattern) => pattern.test(row.title))) return 'junk_pattern_match';
  return null;
}

function isJunk(row) {
  return getJunkReason(row) !== null;
}

// Same story often gets republished verbatim across sister publications
// (different URL each time, so the DB's unique-URL constraint won't catch it).
// This tracks titles we've already seen — both already in the database and
// within this run — so syndicated repeats get skipped instead of piling up.
function normalizeTitle(title, source) {
  let t = (title || '').trim().toLowerCase();
  // Strip a trailing " | <suffix>" only when the suffix is short (<=20
  // chars) -- that's the shape of an appended site name (e.g. "| Flipboard",
  // "| The Jerusalem Post"), not a real clause in the headline. Real
  // headlines that legitimately contain "|" tend to have longer, sentence-
  // like segments on both sides, so this stays conservative about what it
  // strips. This only affects the in-memory comparison key used for dedup --
  // the original title is still what gets stored in the database.
  const pipeIndex = t.lastIndexOf(' | ');
  if (pipeIndex !== -1 && t.length - pipeIndex - 3 <= 20) {
    t = t.slice(0, pipeIndex);
  }
  // FIX (2026-09-22): Google News search-feed titles append the syndication
  // partner as "<story> - <Partner Name>" and the partner rotates on every
  // poll -- confirmed live: "Mideast Wars Yemen - dailyrecordnews.com" /
  // "- The Herald Journal" / "- Goshen News" / "- Dayton Daily News", all
  // the same underlying story, none matching each other under the old key.
  // Scoped strictly to source === 'news.google.com' so no other outlet's
  // legitimate use of " - " in a real headline is affected. Threshold is
  // wider than the pipe case (40 vs 20 chars) because outlet names here run
  // longer, e.g. "Bluefield Daily Telegraph" (25 chars), "South China
  // Morning Post" (25 chars) -- confirmed against real leaked examples.
  if (source === 'news.google.com') {
    const dashIndex = t.lastIndexOf(' - ');
    if (dashIndex !== -1 && t.length - dashIndex - 3 <= 40) {
      t = t.slice(0, dashIndex);
    }
  }
  return t.trim();
}

async function loadExistingTitles() {
  // FIX (2026-09-22): the old unpaginated select() was silently capped at
  // Supabase/PostgREST's default ~1000-row limit -- with 93k+ rows in
  // `articles`, that meant the dedup Set covered a near-random ~1% slice of
  // history, not "everything already ingested" as the comment always
  // claimed. Scoped to a 14-day lookback (matches the trim-stale-articles
  // retention window already in place -- nothing older survives in the DB
  // regardless) and paginated in 1000-row pages as a safety net in case
  // even the 14-day window exceeds the default page size (it does: ~90k
  // rows over ~60 days is easily >1000 rows per 14-day slice).
  const PAGE_SIZE = 1000;
  // EGRESS FIX (2026-10-03): was 14 days (~85 paginated GETs per run, ~10MB
  // downloaded every run -- the confirmed cause of 12GB/mo Supabase egress).
  // Syndicated duplicates land within hours/days of each other, and the
  // url_key upsert is the hard backstop for exact repeats, so a 2-day window
  // keeps dedup quality while cutting this download ~85%.
  const TITLE_DEDUP_DAYS = Number(process.env.TITLE_DEDUP_DAYS) || 2;
  const sinceIso = new Date(Date.now() - TITLE_DEDUP_DAYS * 24 * 60 * 60 * 1000).toISOString();
  const titles = new Set();
  let from = 0;
  for (;;) {
    const { data, error } = await supabase
      .from('articles')
      .select('title, source')
      .gte('created_at', sinceIso)
      .range(from, from + PAGE_SIZE - 1);
    if (error) {
      console.error('Could not load existing titles for dedup, continuing with what was loaded so far:', error.message);
      break;
    }
    if (!data || data.length === 0) break;
    for (const row of data) titles.add(normalizeTitle(row.title, row.source));
    if (data.length < PAGE_SIZE) break;
    from += PAGE_SIZE;
  }
  return titles;
}

async function upsertRows(countryName, rows, seenTitles) {
  const noJunk = [];
  const reasonCounts = {};
  const blockedSources = new Set();
  for (const row of rows) {
    const reason = getJunkReason(row);
    if (reason === null) {
      noJunk.push(row);
    } else {
      reasonCounts[reason] = (reasonCounts[reason] || 0) + 1;
      if (reason === 'not_relevant_to_country' && row.source) {
        blockedSources.add(row.source);
      }
    }
  }
  const junkSkipped = rows.length - noJunk.length;

  const deduped = [];
  let dupeSkipped = 0;
  for (const row of noJunk) {
    const key = normalizeTitle(row.title, row.source);
    if (seenTitles.has(key)) {
      dupeSkipped++;
      continue;
    }
    seenTitles.add(key);
    deduped.push(row);
  }

  if (junkSkipped > 0) {
    const breakdown = Object.entries(reasonCounts).map(([reason, count]) => `${reason}: ${count}`).join(', ');
    console.log(`[${countryName}] Filtered out ${junkSkipped} junk/non-news item(s) -- ${breakdown}.`);
    if (blockedSources.size > 0) {
      console.log(`[${countryName}] Sources blocked by allowlist: ${[...blockedSources].join(', ')}`);
    }
  }
  if (dupeSkipped > 0) console.log(`[${countryName}] Skipped ${dupeSkipped} duplicate/syndicated title(s).`);

  if (deduped.length === 0) {
    console.warn(`[${countryName}] No new articles to insert.`);
    return { country: countryName, inserted: 0, rawCount: rows.length, junkSkipped };
  }
  const { error } = await supabase
    .from('articles')
    .upsert(
      deduped.map(({ _rawCategory, ...cleanRow }) => cleanRow),
      { onConflict: 'url_key', ignoreDuplicates: true }
    );

  if (error) {
    console.error(`[${countryName}] Supabase insert error: ${error.message}`);
    return { country: countryName, inserted: 0, error: error.message, rawCount: rows.length, junkSkipped };
  }
  console.log(`[${countryName}] Upserted ${deduped.length} articles.`);
  return { country: countryName, inserted: deduped.length, rawCount: rows.length, junkSkipped };
}

// Extracts a readable domain from a URL to use as the source label.
// Both remaining APIs return source info in a different format (NewsData: a
// slug like "aa_tr", Currents: nothing usable at all), so
// deriving the domain from the article's own URL is the one thing that's
// consistent across both — needed so blocklist/allowlist matching
// actually works uniformly instead of silently missing entries whose slug
// happened not to match (this is why openpr/bignewsnetwork/chinanationalnews
// were still leaking through the existing blocklist despite being listed).
// Caps description length. Some sources return a real full article body in
// the description field instead of a short teaser (seen up to 15,000+
// characters) -- inconsistent with the ~200-300 character summaries most
// sources return, and a likely contributor to unpredictable "Read more"
// behavior on the frontend, which is built and tested against short teasers.
// Capping here keeps "description" meaning the same thing regardless of
// which of the 3 APIs or which specific source produced it.
const MAX_DESCRIPTION_LENGTH = 500;

// Decodes the small set of HTML entities that actually show up in
// description text from these sources (confirmed via a live data audit:
// &amp;, &#39;, &nbsp;, &quot; all leaking through unescaped). Not a full
// HTML-entity library -- deliberately narrow to what's actually seen,
// rather than pulling in a dependency for this.
function decodeHtmlEntities(text) {
  return text
    .replace(/&nbsp;/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&#(\d+);/g, (_, code) => String.fromCharCode(Number(code)));
}

// CRASH FIX (2026-08-02): a real RSS run died with "RangeError: Invalid
// time value" thrown from Date.toISOString() on an unparseable date string
// from one feed -- and because it was unhandled, it didn't just drop that
// item, it killed the *entire remaining run*, silently losing every
// country still queued behind it. This same unguarded new Date(x)
// .toISOString() pattern existed in three places in this file's own
// fetchers too (just not yet triggered here -- NewsData/Currents
// tend to return cleaner date formats than arbitrary RSS feeds, but
// there's no guarantee that holds forever). Centralizing the safe version
// here, shared by both ingestion paths, so neither can regress back to the
// crashing pattern independently.
function safeParseDate(value) {
  if (!value) return null;
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return null;
  // FUTURE-DATE GUARD (2026-10-03): a thebulletin.be item with a pubDate two
  // months ahead sorted to the top of every feed (feed orders by
  // published_at desc). Clamp anything >1 day ahead to "now".
  if (d.getTime() > Date.now() + 24 * 60 * 60 * 1000) return new Date().toISOString();
  return d.toISOString();
}

function capDescription(text) {
  if (!text) return text;
  // Strip raw HTML tags first -- confirmed via a live data audit that
  // sources like NewsData.io sometimes return description fields with
  // literal <p> tags still in them, which were previously stored and shown
  // to users as-is. Replaced with a space (not deleted outright) so
  // "word</p><p>word" doesn't become "wordword" with no separator.
  const stripped = decodeHtmlEntities(text.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim());
  if (stripped.length <= MAX_DESCRIPTION_LENGTH) return stripped;
  return stripped.slice(0, MAX_DESCRIPTION_LENGTH).trim() + '...';
}

function domainFromUrl(url) {
  try {
    return new URL(url).hostname.replace(/^www\./, '');
  } catch {
    return 'unknown';
  }
}

async function fetchNewsData(country) {
  const url = `https://newsdata.io/api/1/latest?apikey=${NEWSDATA_API_KEY}&country=${country.code.toLowerCase()}&language=en`;
  const res = await fetch(url);
  const data = await res.json();
  if (data.status !== 'success') throw new Error(data.message || 'NewsData.io error');

  const rows = (data.results || [])
    .filter((item) => item.title && item.link)
    .map((item) => ({
      source: domainFromUrl(item.link),
      country: country.code,
      topic: mapTopic(item.category, item.title),
      title: item.title,
      description: capDescription(item.description) || null,
      url: item.link,
      published_at: safeParseDate(item.pubDate),
      ingested_via: 'newsdata',
      _rawCategory: item.category,
    }));
  return rows;
}

// Currents only supports 70+ countries total (confirmed via their own docs
// and, definitively, via a live call to this endpoint on 2026-07-22), not
// the 100+ country codes this project was routing to it by default-fill
// logic. Every unsupported code was throwing a 400 on every single run --
// confirmed 57 of the ~100 Currents-assigned countries at the time this was
// added. Fetched live each run (Currents can add/remove supported regions
// over time, and this is cheap -- one extra request) rather than trusting a
// hardcoded snapshot to stay accurate. Falls back to the snapshot below
// only if the live call itself fails, so a transient hiccup on this one
// endpoint doesn't take down the whole run's Currents assignment.
const CURRENTS_SUPPORTED_REGIONS_FALLBACK = new Set([
  'US','TW','DE','GB','CN','IN','ES','IT','PL','AU','MY','SG','CA','KR','DK',
  'FR','BE','JP','AT','PT','PH','HK','AR','VE','BR','FI','ID','VN','MX','GR',
  'NL','NO','NZ','RU','SA','CH','TH','AE','IE','IR','IQ','RO','AF','ZW','MM',
  'SE','PE','PA','EG','TR','IL','CZ','BD','NG','KE','CL','UY','EC','RS','HU',
  'SI','GH','BO','PK','CO','PY','PS','EE','LB','QA','KW','KH','NP','LU','BA',
]);

async function fetchCurrentsSupportedRegions() {
  try {
    const res = await fetch(`https://api.currentsapi.services/v1/available/regions?apiKey=${CURRENTS_API_KEY}`);
    const data = await res.json();
    if (data.status !== 'ok' || !data.regions) throw new Error('Unexpected response shape');
    // data.regions is { "Country Name": "CODE" } -- we only need the codes.
    // Excludes non-ISO aggregate entries (EU, ASIA, INT, and NK for North
    // Korea, whose real ISO code is KP and isn't in countries.json anyway)
    // implicitly, since we only ever look codes up against real configured
    // countries later.
    return new Set(Object.values(data.regions));
  } catch (err) {
    console.warn(`Could not fetch live Currents region list (${err.message}) -- using last-known snapshot instead.`);
    return CURRENTS_SUPPORTED_REGIONS_FALLBACK;
  }
}

async function fetchCurrents(country) {
  const url = `https://api.currentsapi.services/v1/latest-news?language=en&country=${country.code}&apiKey=${CURRENTS_API_KEY}`;
  const res = await fetch(url);
  const rawText = await res.text();
  let data;
  try {
    data = JSON.parse(rawText);
  } catch {
    // Non-JSON body (e.g. plain-text rate-limit page) -- surface status + raw body directly.
    throw new Error(`Currents API error (HTTP ${res.status}, non-JSON body): ${rawText.slice(0, 200)}`);
  }
  if (data.status !== 'ok') {
    throw new Error(`Currents API error (HTTP ${res.status}): ${data.message || '[no message field]'}`);
  }

  const rows = (data.news || [])
    .filter((item) => item.title && item.url)
    .map((item) => ({
      source: domainFromUrl(item.url), // real domain, not a hardcoded label — needed so source-blocklist filtering actually works
      country: country.code,
      topic: mapTopic(item.category, item.title),
      title: item.title,
      description: capDescription(item.description) || null,
      url: item.url,
      published_at: safeParseDate(item.published),
      ingested_via: 'currents',
      _rawCategory: item.category,
    }));
  return rows;
}

// Weighted allocation across the two remaining providers. NewsData caps
// around 200 req/day, Currents 1,000/day -- NewsData gets a hard cap with
// real margin below its ceiling, Currents absorbs everything else since
// it has by far the most headroom.
const SOURCE_CAPS = {
  'NewsData.io': 20,  // ~160 req/day -- safe margin under its 200/day cap
  // Currents: uncapped here, absorbs everything beyond the cap above.
  // Verified via Currents' own official pricing page (2026-07-16): free
  // tier is 1,000 req/day. ~20% safety margin below that puts a soft target
  // around 800 req/day (100 countries at 8 runs/day) -- revisit allocation
  // if growth approaches that.
};

const SOURCES = [
  { name: 'NewsData.io', fetcher: fetchNewsData },
  { name: 'Currents', fetcher: fetchCurrents },
];

// Manual overrides -- specific countries forced onto a different source
// than the generic weighted-fill would assign, based on real evidence that
// their default source consistently fails for them.
//
// Started as a 6-country experiment (PL, UA, MA, CL, SA, AE all moved to
// NewsData.io after Currents produced nothing for them). Checked results
// against live data after several runs:
//   PL: WORKED -- picked up parkiet.com, a genuine Polish outlet.
//   UA: WORKED WELL -- 51 articles across 5 real Ukrainian outlets
//       (kyivindependent.com, kyivpost.com, pravda.com.ua, ukrinform.net).
//   MA, CL, SA, AE: DID NOT WORK -- still stuck at 1-4 articles each even
//       on NewsData.io. Keeping them overridden was pure NewsData quota
//       overhead with nothing to show for it, so they're reverted here to
//       default routing (which sends them to Currents) rather than
//       continuing to burn NewsData capacity on a fix that isn't fixing
//       anything. Revisit as genuine coverage gaps, not an allowlist problem.
const SOURCE_OVERRIDES = {
  PL: 'NewsData.io',
  UA: 'NewsData.io',
};

// Assigns each country a source by filling NewsData up to its cap first (in countries.json order), then routing everything else to
// Currents -- EXCEPT countries Currents doesn't actually support (see
// fetchCurrentsSupportedRegions above), which get null instead of a
// guaranteed-400 Currents call every single run. Deterministic and easy to
// reason about; re-run this assignment whenever countries.json changes
// rather than trying to preserve old per-country assignments -- the caps
// are what matter, not stability of which specific country landed on which
// source.
function assignSources(countryList, currentsSupportedRegions) {
  const counts = { 'NewsData.io': 0, 'Currents': 0 };
  return countryList.map((country) => {
    // Overrides are handled first and returned immediately -- they must NOT
    // touch the fill counters below, or they silently consume cap slots
    // meant for the normal weighted assignment (the bug that let NewsData.io
    // creep to 26 real countries / 208 req/day against its ~200/day cap).
    if (SOURCE_OVERRIDES[country.code]) {
      return SOURCES.find((s) => s.name === SOURCE_OVERRIDES[country.code]);
    }
    let sourceName;
    if (counts['NewsData.io'] < SOURCE_CAPS['NewsData.io']) {
      sourceName = 'NewsData.io';
    } else if (currentsSupportedRegions.has(country.code)) {
      sourceName = 'Currents';
    } else {
      // No viable API source for this country at current caps -- do not
      // burn a request on a call that's guaranteed to 400. This is a real,
      // known gap (candidate for RSS or a future dedicated source), not a
      // transient failure, so it's surfaced separately in the run summary
      // rather than mixed in with genuine errors.
      counts['Currents']++; // still counts toward "would have gone to Currents" bookkeeping below
      return null;
    }
    counts[sourceName]++;
    return SOURCES.find((s) => s.name === sourceName);
  });
}

async function main() {
  console.log('Checking Currents-supported regions...');
  const currentsSupportedRegions = await fetchCurrentsSupportedRegions();
  console.log(`Currents supports ${currentsSupportedRegions.size} region codes.\n`);

  const sourceAssignments = assignSources(countries, currentsSupportedRegions);
  const noSourceCount = sourceAssignments.filter((s) => s === null).length;
  console.log(`Starting ingestion for ${countries.length} countries across ${SOURCES.length} sources...`);
  if (noSourceCount > 0) {
    console.log(`(${noSourceCount} countries have no viable API source this run -- skipped, not attempted -- see summary below)\n`);
  } else {
    console.log('');
  }

  const seenTitles = await loadExistingTitles();
  console.log(`Loaded ${seenTitles.size} existing titles for dedup.\n`);

  const results = [];
  const skipped = [];
  for (let i = 0; i < countries.length; i++) {
    const country = countries[i];
    const source = sourceAssignments[i];

    if (source === null) {
      // Known, expected gap -- not attempted, not an error. Tracked
      // separately so it doesn't get mixed in with genuine failures below.
      skipped.push(country.name);
      continue;
    }

    try {
      const rows = await source.fetcher(country);
      const result = await upsertRows(`${country.name} via ${source.name}`, rows, seenTitles);
      results.push(result);
    } catch (err) {
      console.error(`[${country.name} via ${source.name}] Failed: ${err.message}`);
      results.push({ country: country.name, inserted: 0, error: err.message });
    }

    await sleep(1500); // stay comfortably under each source's short-window rate limit
  }

  const totalInserted = results.reduce((sum, r) => sum + r.inserted, 0);
  const failed = results.filter((r) => r.error || r.inserted === 0);

  console.log(`\nDone. ${totalInserted} articles processed across ${countries.length - skipped.length} attempted countries (${skipped.length} skipped -- no API source).`);
  if (failed.length > 0) {
    console.log(`\nCountries with issues (0 articles or errors):`);
    failed.forEach((r) => {
      if (r.error) {
        console.log(`  - ${r.country}: ${r.error}`);
      } else if (r.rawCount > 0) {
        // Real results came back but the relevance/junk filters rejected all
        // of them -- a completely different problem than a genuine empty API
        // result, and one that was previously invisible because both cases
        // printed the same "(empty result)" label.
        console.log(`  - ${r.country} (${r.rawCount} returned, ${r.junkSkipped} filtered -- 100% rejected, see "Sources blocked" line above)`);
      } else {
        console.log(`  - ${r.country} (empty result -- API genuinely returned nothing)`);
      }
    });
  }
  if (skipped.length > 0) {
    console.log(`\nSkipped -- no viable API source at current caps (candidates for RSS or a dedicated fix, not errors):`);
    skipped.forEach((name) => console.log(`  - ${name}`));
  }

  console.log('\nClustering related stories across countries...');
  // max_batch_size explicitly bounded, and a hard client-side timeout added,
  // for the same reason as ingest-rss.js's clustering call: PostgREST routes
  // every request through the 'authenticator' role (statement_timeout=8s),
  // and that session-level timeout carries through the role switch into
  // service_role since service_role has no override of its own -- so this
  // call was actually capped at 8s server-side all along (not the 2-minute
  // database default), with no client-side timeout to fail fast/cleanly if
  // it ran long. 40 gives a bit more headroom than RSS's 30 since this runs
  // far less often (every 3h vs every 15min) and can afford a slightly
  // bigger batch while staying comfortably under the real 8s ceiling.
  //
  // A live data audit (2026-07-28) found only 1.6% of the last 7 days'
  // articles had ever been clustered, 6,900+ backlogged -- one 40-item call
  // per 3-hour run is nowhere near enough at current volume. Same fix as
  // ingest-rss.js: call the RPC multiple times per run, each still safely
  // under 8s, instead of raising the per-call batch size (which would blow
  // the real ceiling -- confirmed directly: a manual 3000-item test call
  // failed with a Postgres statement-timeout error).
  const CLUSTER_HARD_TIMEOUT_MS = 15000; // reduced from 60000 (2026-07-29) -- same reasoning as ingest-rss.js, no reason to allow a 6min worst case when 15s per call is already ~2x the real 8s server-side ceiling
  // max_batch_size reduced from 40 to 6, calls raised from 6 to 20
  // (2026-08-03): same root cause and fix as ingest-rss.js -- the table
  // has grown to ~53K articles, and direct EXPLAIN ANALYZE against
  // production data confirms each trigram lookup now costs ~300-530ms
  // (GIN index bitmap scan cost at this table size, not bloat). At 40
  // rows x up to 2 lookups x ~400ms, that's 32-42s per call against the
  // real ~8s ceiling -- matches the "canceling statement due to statement
  // timeout" seen in this run's logs. 6 rows x 2 x ~530ms worst case =
  // ~6.4s, safely under 8s.
  // max_batch_size reduced further from 6 to 3, calls raised from 20 to 35
  // (2026-08-06): same root cause and fix as ingest-rss.js -- table growth
  // eroded the safety margin again (per-lookup cost now ~697ms, up from
  // ~300-530ms when 6 was tuned).
  // max_batch_size reduced again from 3 to 2, calls raised from 35 to 50
  // (2026-08-06, same day) -- same reasoning as ingest-rss.js: the new
  // same-country matching passes roughly doubled worst-case per-row cost.
  const CLUSTER_CALLS_PER_RUN = 50;
  let clusteredOk = 0;
  for (let i = 0; i < CLUSTER_CALLS_PER_RUN; i++) {
    const clusterTimeout = new Promise((resolve) =>
      setTimeout(() => resolve({ error: { message: `Hard timeout after ${CLUSTER_HARD_TIMEOUT_MS}ms -- clustering RPC did not respond in time` } }), CLUSTER_HARD_TIMEOUT_MS)
    );
    const { error: clusterError } = await Promise.race([
      supabase.rpc('cluster_related_articles', { max_batch_size: 2 }),
      clusterTimeout,
    ]);
    if (clusterError) {
      console.error(`Clustering call ${i + 1}/${CLUSTER_CALLS_PER_RUN} failed (non-fatal): ${clusterError.message}`);
      break;
    }
    clusteredOk++;
  }
  console.log(`Clustering complete (${clusteredOk}/${CLUSTER_CALLS_PER_RUN} calls succeeded).`);
}

// Only auto-run when executed directly (node ingest.js), not when required
// as a module -- ingest-rss.js imports the filtering functions below without
// wanting to trigger a full NewsData/Currents run as a side effect.
if (require.main === module) {
  main()
    .then(() => {
      // Force a clean exit -- same fix as ingest-rss.js, same reason:
      // without this, Node waits for the event loop to empty naturally,
      // and supabase-js's keep-alive HTTP connections can keep the process
      // alive indefinitely after all real work is done. Hadn't been
      // observed failing this way here yet, but no reason to leave it
      // exposed to the same risk now that the root cause is understood.
      process.exit(0);
    })
    .catch((err) => {
      console.error('Ingestion failed:', err);
      process.exit(1);
    });
}

// Shared with ingest-rss.js -- one filtering brain, two ingestion paths.
// Deliberately NOT re-exporting the API fetchers (fetchNewsData/
// fetchCurrents) or main() itself -- RSS has its own fetch/parse logic, it
// only needs the junk-detection and text-processing functions.
module.exports = {
  getJunkReason,
  isJunk,
  capDescription,
  safeParseDate,
  mentionsCountry,
  isNonEnglish,
  isPrWireContent,
  mapTopic,
  TOPIC_KEYWORDS,
  JUNK_PATTERNS,
  normalizeTitle,
  safeStringify,
  COUNTRY_NAME_BY_CODE,
  ALLOWLIST_BY_COUNTRY,
  BLOCKED_SOURCE_DOMAINS,
  isBlockedSource,
};
