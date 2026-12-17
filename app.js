/**
 * WIKIPEDIA SYNAPSE — Global Knowledge Neural Map
 * Real-time SSE streaming from Wikimedia EventStreams
 * High-Efficiency Architecture with Interactive Inspector & Zen Controls
 */

// ==========================================
// 1. CONFIGURATION & STATE
// ==========================================
const CONFIG = {
  defaultStyle: 'dark',
  styles: {
    dark: {
      url: 'https://tiles.openfreemap.org/styles/dark',
      bgColor: 'rgb(27, 27, 29)' // matches OpenFreeMap Dark water fill rgb(27, 27, 29)
    },
    liberty: {
      url: 'https://tiles.openfreemap.org/styles/liberty',
      bgColor: 'rgb(158, 189, 255)' // matches Liberty water fill rgb(158, 189, 255)
    },
    carto: {
      url: 'https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json',
      bgColor: '#2c353c' // matches Carto Dark Matter water fill #2c353c
    }
  },
  maxActiveArcs: 90,
  maxShockwaves: 60,
  maxParticles: 250,
  maxFeedItems: 30,
  arcSpeed: 0.0075, // ~2.2s flight time
  streamUrl: 'https://stream.wikimedia.org/v2/stream/recentchange'
};

const STATE = {
  map: null,
  canvas: null,
  ctx: null,
  dpr: window.devicePixelRatio || 1,
  audioEnabled: false,
  zenMode: false,
  geoFilterOnly: true,
  hideBots: false,
  feedCollapsed: false,
  view3D: true,
  currentStyle: 'dark',

  // Feed freeze/pause state
  feedHoverPaused: false,
  feedManualPaused: false,
  selectedCard: null,
  selectedItem: null,

  // Feed language filtering & translation
  autoTranslate: false,
  selectedLanguage: 'all',
  translationCache: new Map(),

  // Global edit scoreboard state
  scoreboardOpen: false,
  scoreboardDirty: false,
  ipCountryCache: new Map(),

  // Real-time animation buffers
  arcs: [],
  shockwaves: [],
  particles: [],

  // Canvas rendering state & object pools
  isRendering: false,
  lastReportedArcCount: -1,
  projectileSprites: null,
  particlePool: [],
  shockwavePool: [],

  // High-efficiency O(1) Telemetry Ring Buffer (12 x 5s = 60s)
  rateBuckets: new Uint16Array(12),
  bucketIndex: 0,
  geoResolvedCount: 0,

  // Bounded Caches
  ipCache: new Map(),
  articleCache: new Map(),
  ipQueue: new Set(),
  isProcessingIpQueue: false,

  // Tab visibility
  hiddenSince: 0,

  // Event stream connection health
  eventSource: null,
  lastEventAt: 0,
  streamRetryMs: 0,
  streamReconnectTimer: null
};

// ISO 3166-1 alpha-2 country code to full English country name
const ISO_COUNTRIES = {
  AF: 'Afghanistan', AL: 'Albania', DZ: 'Algeria', AD: 'Andorra', AO: 'Angola',
  AG: 'Antigua and Barbuda', AR: 'Argentina', AM: 'Armenia', AU: 'Australia', AT: 'Austria',
  AZ: 'Azerbaijan', BS: 'Bahamas', BH: 'Bahrain', BD: 'Bangladesh', BB: 'Barbados',
  BY: 'Belarus', BE: 'Belgium', BZ: 'Belize', BJ: 'Benin', BT: 'Bhutan',
  BO: 'Bolivia', BA: 'Bosnia and Herzegovina', BW: 'Botswana', BR: 'Brazil', BN: 'Brunei',
  BG: 'Bulgaria', BF: 'Burkina Faso', BI: 'Burundi', KH: 'Cambodia', CM: 'Cameroon',
  CA: 'Canada', CV: 'Cape Verde', CF: 'Central African Republic', TD: 'Chad', CL: 'Chile',
  CN: 'China', CO: 'Colombia', KM: 'Comoros', CG: 'Congo', CD: 'DR Congo',
  CR: 'Costa Rica', HR: 'Croatia', CU: 'Cuba', CY: 'Cyprus', CZ: 'Czechia',
  DK: 'Denmark', DJ: 'Djibouti', DM: 'Dominica', DO: 'Dominican Republic', EC: 'Ecuador',
  EG: 'Egypt', SV: 'El Salvador', GQ: 'Equatorial Guinea', ER: 'Eritrea', EE: 'Estonia',
  SZ: 'Eswatini', ET: 'Ethiopia', FJ: 'Fiji', FI: 'Finland', FR: 'France',
  GA: 'Gabon', GM: 'Gambia', GE: 'Georgia', DE: 'Germany', GH: 'Ghana',
  GR: 'Greece', GD: 'Grenada', GT: 'Guatemala', GN: 'Guinea', GW: 'Guinea-Bissau',
  GY: 'Guyana', HT: 'Haiti', HN: 'Honduras', HU: 'Hungary', IS: 'Iceland',
  IN: 'India', ID: 'Indonesia', IR: 'Iran', IQ: 'Iraq', IE: 'Ireland',
  IL: 'Israel', IT: 'Italy', JM: 'Jamaica', JP: 'Japan', JO: 'Jordan',
  KZ: 'Kazakhstan', KE: 'Kenya', KI: 'Kiribati', KP: 'North Korea', KR: 'South Korea',
  KW: 'Kuwait', KG: 'Kyrgyzstan', LA: 'Laos', LV: 'Latvia', LB: 'Lebanon',
  LS: 'Lesotho', LR: 'Liberia', LY: 'Libya', LI: 'Liechtenstein', LT: 'Lithuania',
  LU: 'Luxembourg', MG: 'Madagascar', MW: 'Malawi', MY: 'Malaysia', MV: 'Maldives',
  ML: 'Mali', MT: 'Malta', MH: 'Marshall Islands', MR: 'Mauritania', MU: 'Mauritius',
  MX: 'Mexico', FM: 'Micronesia', MD: 'Moldova', MC: 'Monaco', MN: 'Mongolia',
  ME: 'Montenegro', MA: 'Morocco', MZ: 'Mozambique', MM: 'Myanmar', NA: 'Namibia',
  NR: 'Nauru', NP: 'Nepal', NL: 'Netherlands', NZ: 'New Zealand', NI: 'Nicaragua',
  NE: 'Niger', NG: 'Nigeria', MK: 'North Macedonia', NO: 'Norway', OM: 'Oman',
  PK: 'Pakistan', PW: 'Palau', PS: 'Palestine', PA: 'Panama', PG: 'Papua New Guinea',
  PY: 'Paraguay', PE: 'Peru', PH: 'Philippines', PL: 'Poland', PT: 'Portugal',
  QA: 'Qatar', RO: 'Romania', RU: 'Russia', RW: 'Rwanda', KN: 'Saint Kitts and Nevis',
  LC: 'Saint Lucia', VC: 'Saint Vincent', WS: 'Samoa', SM: 'San Marino', ST: 'Sao Tome and Principe',
  SA: 'Saudi Arabia', SN: 'Senegal', RS: 'Serbia', SC: 'Seychelles', SL: 'Sierra Leone',
  SG: 'Singapore', SK: 'Slovakia', SI: 'Slovenia', SB: 'Solomon Islands', SO: 'Somalia',
  ZA: 'South Africa', SS: 'South Sudan', ES: 'Spain', LK: 'Sri Lanka', SD: 'Sudan',
  SR: 'Suriname', SE: 'Sweden', CH: 'Switzerland', SY: 'Syria', TW: 'Taiwan',
  TJ: 'Tajikistan', TZ: 'Tanzania', TH: 'Thailand', TL: 'Timor-Leste', TG: 'Togo',
  TO: 'Tonga', TT: 'Trinidad and Tobago', TN: 'Tunisia', TR: 'Turkey', TM: 'Turkmenistan',
  TV: 'Tuvalu', UG: 'Uganda', UA: 'Ukraine', AE: 'United Arab Emirates', GB: 'United Kingdom',
  US: 'United States', UY: 'Uruguay', UZ: 'Uzbekistan', VU: 'Vanuatu', VA: 'Vatican City',
  VE: 'Venezuela', VN: 'Vietnam', YE: 'Yemen', ZM: 'Zambia', ZW: 'Zimbabwe'
};

// Reverse lookup: lowercase country name -> ISO 2-letter code
const COUNTRY_NAME_TO_CODE = {};
for (const [code, name] of Object.entries(ISO_COUNTRIES)) {
  COUNTRY_NAME_TO_CODE[name.toLowerCase()] = code;
}

// Map country name or ISO code to unicode flag emoji
function getCountryFlag(countryName, fallback = '🌐') {
  if (!countryName) return fallback;
  const cleanName = countryName.toLowerCase().trim();
  let code = COUNTRY_NAME_TO_CODE[cleanName];
  if (!code && countryName.length === 2) {
    code = countryName.toUpperCase();
  }
  if (code && code.length === 2 && ISO_COUNTRIES[code]) {
    const codePoints = code
      .toUpperCase()
      .split('')
      .map(c => 127397 + c.charCodeAt(0));
    return String.fromCodePoint(...codePoints);
  }
  return fallback;
}

// Searchable list of Wikipedia languages with primary country codes and English names
const LANGUAGE_OPTIONS = [
  { code: 'all', name: 'All Languages', flag: '🌐', countries: ['All', 'Global', 'World'] },
  { code: 'en', name: 'English', flag: '🇺🇸', countries: ['US', 'GB', 'CA', 'AU', 'NZ', 'IE', 'ZA', 'United States', 'United Kingdom', 'Canada', 'Australia', 'New Zealand', 'Ireland', 'South Africa'] },
  { code: 'de', name: 'German', flag: '🇩🇪', countries: ['DE', 'AT', 'CH', 'Germany', 'Austria', 'Switzerland'] },
  { code: 'ja', name: 'Japanese', flag: '🇯🇵', countries: ['JP', 'Japan'] },
  { code: 'fr', name: 'French', flag: '🇫🇷', countries: ['FR', 'CA', 'BE', 'CH', 'France', 'Canada', 'Belgium', 'Switzerland'] },
  { code: 'es', name: 'Spanish', flag: '🇪🇸', countries: ['ES', 'MX', 'AR', 'CO', 'CL', 'PE', 'Spain', 'Mexico', 'Argentina', 'Colombia', 'Chile', 'Peru'] },
  { code: 'ru', name: 'Russian', flag: '🇷🇺', countries: ['RU', 'BY', 'KZ', 'Russia', 'Belarus', 'Kazakhstan'] },
  { code: 'zh', name: 'Chinese', flag: '🇨🇳', countries: ['CN', 'TW', 'HK', 'SG', 'China', 'Taiwan', 'Hong Kong', 'Singapore'] },
  { code: 'it', name: 'Italian', flag: '🇮🇹', countries: ['IT', 'CH', 'Italy', 'Switzerland'] },
  { code: 'pt', name: 'Portuguese', flag: '🇵🇹', countries: ['BR', 'PT', 'Brazil', 'Portugal'] },
  { code: 'nl', name: 'Dutch', flag: '🇳🇱', countries: ['NL', 'BE', 'Netherlands', 'Belgium'] },
  { code: 'pl', name: 'Polish', flag: '🇵🇱', countries: ['PL', 'Poland'] },
  { code: 'sv', name: 'Swedish', flag: '🇸🇪', countries: ['SE', 'Sweden'] },
  { code: 'uk', name: 'Ukrainian', flag: '🇺🇦', countries: ['UA', 'Ukraine'] },
  { code: 'ar', name: 'Arabic', flag: '🇸🇦', countries: ['SA', 'EG', 'AE', 'IQ', 'MA', 'DZ', 'Saudi Arabia', 'Egypt', 'United Arab Emirates', 'Iraq', 'Morocco', 'Algeria'] },
  { code: 'ko', name: 'Korean', flag: '🇰🇷', countries: ['KR', 'Korea', 'South Korea'] },
  { code: 'vi', name: 'Vietnamese', flag: '🇻🇳', countries: ['VN', 'Vietnam'] },
  { code: 'he', name: 'Hebrew', flag: '🇮🇱', countries: ['IL', 'Israel'] },
  { code: 'id', name: 'Indonesian', flag: '🇮🇩', countries: ['ID', 'Indonesia'] },
  { code: 'cs', name: 'Czech', flag: '🇨🇿', countries: ['CZ', 'Czech Republic', 'Czechia'] },
  { code: 'fa', name: 'Persian', flag: '🇮🇷', countries: ['IR', 'Iran'] },
  { code: 'tr', name: 'Turkish', flag: '🇹🇷', countries: ['TR', 'Turkey'] },
  { code: 'no', name: 'Norwegian', flag: '🇳🇴', countries: ['NO', 'Norway'] },
  { code: 'fi', name: 'Finnish', flag: '🇫🇮', countries: ['FI', 'Finland'] },
  { code: 'hu', name: 'Hungarian', flag: '🇭🇺', countries: ['HU', 'Hungary'] },
  { code: 'el', name: 'Greek', flag: '🇬🇷', countries: ['GR', 'CY', 'Greece', 'Cyprus'] },
  { code: 'th', name: 'Thai', flag: '🇹🇭', countries: ['TH', 'Thailand'] },
  { code: 'ro', name: 'Romanian', flag: '🇷🇴', countries: ['RO', 'MD', 'Romania', 'Moldova'] },
  { code: 'da', name: 'Danish', flag: '🇩🇰', countries: ['DK', 'Denmark'] },
  { code: 'hi', name: 'Hindi', flag: '🇮🇳', countries: ['IN', 'India'] },
  { code: 'bn', name: 'Bengali', flag: '🇧🇩', countries: ['BD', 'IN', 'Bangladesh', 'India'] },
  { code: 'ms', name: 'Malay', flag: '🇲🇾', countries: ['MY', 'Malaysia'] },
  { code: 'ca', name: 'Catalan', flag: '🇦🇩', countries: ['ES', 'AD', 'Spain', 'Andorra', 'Catalonia'] },
  { code: 'sr', name: 'Serbian', flag: '🇷🇸', countries: ['RS', 'Serbia'] },
  { code: 'hr', name: 'Croatian', flag: '🇭🇷', countries: ['HR', 'Croatia'] },
  { code: 'sk', name: 'Slovak', flag: '🇸🇰', countries: ['SK', 'Slovakia'] },
  { code: 'bg', name: 'Bulgarian', flag: '🇧🇬', countries: ['BG', 'Bulgaria'] },
  { code: 'lt', name: 'Lithuanian', flag: '🇱🇹', countries: ['LT', 'Lithuania'] },
  { code: 'lv', name: 'Latvian', flag: '🇱🇻', countries: ['LV', 'Latvia'] },
  { code: 'et', name: 'Estonian', flag: '🇪🇪', countries: ['EE', 'Estonia'] },
  { code: 'sl', name: 'Slovenian', flag: '🇸🇮', countries: ['SI', 'Slovenia'] },
  { code: 'is', name: 'Icelandic', flag: '🇮🇸', countries: ['IS', 'Iceland'] },
  { code: 'ga', name: 'Irish', flag: '🇮🇪', countries: ['IE', 'Ireland'] },
  { code: 'cy', name: 'Welsh', flag: '🏴󠁧󠁢󠁷󠁬󠁳󠁿', countries: ['GB', 'United Kingdom', 'Wales'] },
  { code: 'eu', name: 'Basque', flag: '🇪🇸', countries: ['ES', 'FR', 'Spain', 'France', 'Basque'] },
  { code: 'gl', name: 'Galician', flag: '🇪🇸', countries: ['ES', 'Spain', 'Galicia'] },
  { code: 'ka', name: 'Georgian', flag: '🇬🇪', countries: ['GE', 'Georgia'] },
  { code: 'hy', name: 'Armenian', flag: '🇦🇲', countries: ['AM', 'Armenia'] },
  { code: 'az', name: 'Azerbaijani', flag: '🇦🇿', countries: ['AZ', 'Azerbaijan'] },
  { code: 'ur', name: 'Urdu', flag: '🇵🇰', countries: ['PK', 'IN', 'Pakistan', 'India'] },
  { code: 'ta', name: 'Tamil', flag: '🇮🇳', countries: ['IN', 'LK', 'SG', 'India', 'Sri Lanka', 'Singapore'] },
  { code: 'te', name: 'Telugu', flag: '🇮🇳', countries: ['IN', 'India'] },
  { code: 'ml', name: 'Malayalam', flag: '🇮🇳', countries: ['IN', 'India'] },
  { code: 'kn', name: 'Kannada', flag: '🇮🇳', countries: ['IN', 'India'] },
  { code: 'mr', name: 'Marathi', flag: '🇮🇳', countries: ['IN', 'India'] },
  { code: 'sw', name: 'Swahili', flag: '🇰🇪', countries: ['KE', 'TZ', 'UG', 'Kenya', 'Tanzania', 'Uganda'] },
  { code: 'af', name: 'Afrikaans', flag: '🇿🇦', countries: ['ZA', 'NA', 'South Africa', 'Namibia'] },
  { code: 'tl', name: 'Tagalog', flag: '🇵🇭', countries: ['PH', 'Philippines'] },
  { code: 'la', name: 'Latin', flag: '🏛️', countries: ['VA', 'Vatican', 'Latin'] },
  { code: 'eo', name: 'Esperanto', flag: '🌐', countries: ['Esperanto', 'International'] }
];

// Offline coordinate-to-country bounding boxes [minLon, minLat, maxLon, maxLat, CountryName]
const COUNTRY_BOUNDING_BOXES = [
  [-125, 24, -66, 49, 'United States'],
  [-141, 49, -52, 70, 'Canada'],
  [-118, 14, -86, 33, 'Mexico'],
  [-5, 41, 10, 51, 'France'],
  [-10, 49, 2, 61, 'United Kingdom'],
  [5, 47, 16, 55, 'Germany'],
  [6, 35, 19, 47, 'Italy'],
  [-10, 35, 5, 44, 'Spain'],
  [-10, 36, -6, 42, 'Portugal'],
  [3, 50, 8, 54, 'Netherlands'],
  [2, 49, 7, 52, 'Belgium'],
  [5, 45, 11, 48, 'Switzerland'],
  [9, 46, 18, 49, 'Austria'],
  [14, 49, 24, 55, 'Poland'],
  [12, 48, 19, 51, 'Czechia'],
  [19, 34, 30, 42, 'Greece'],
  [25, 35, 45, 42, 'Turkey'],
  [20, 44, 40, 53, 'Ukraine'],
  [20, 50, 180, 75, 'Russia'],
  [129, 30, 146, 46, 'Japan'],
  [125, 33, 131, 39, 'South Korea'],
  [73, 18, 135, 53, 'China'],
  [119, 21, 123, 26, 'Taiwan'],
  [68, 6, 97, 36, 'India'],
  [113, -44, 154, -10, 'Australia'],
  [166, -48, 179, -34, 'New Zealand'],
  [-74, -34, -34, 5, 'Brazil'],
  [-74, -55, -53, -21, 'Argentina'],
  [-76, -56, -66, -17, 'Chile'],
  [-82, -19, -68, 0, 'Peru'],
  [-79, -5, -66, 13, 'Colombia'],
  [95, -11, 141, 6, 'Indonesia'],
  [97, 5, 106, 21, 'Thailand'],
  [102, 8, 110, 24, 'Vietnam'],
  [116, 4, 127, 21, 'Philippines'],
  [16, -35, 33, -22, 'South Africa'],
  [24, 21, 37, 32, 'Egypt'],
  [34, 29, 36, 33, 'Israel'],
  [36, 16, 56, 32, 'Saudi Arabia'],
  [51, 22, 57, 26, 'United Arab Emirates']
];

// Worldwide country centroids for nearest-neighbor fallback
const COUNTRY_CENTROIDS = [
  { name: 'United States', lon: -98.58, lat: 39.83 },
  { name: 'Canada', lon: -106.35, lat: 56.13 },
  { name: 'Mexico', lon: -102.55, lat: 23.63 },
  { name: 'Brazil', lon: -51.93, lat: -14.24 },
  { name: 'Argentina', lon: -63.62, lat: -38.42 },
  { name: 'Chile', lon: -71.54, lat: -35.68 },
  { name: 'Colombia', lon: -74.30, lat: 4.57 },
  { name: 'Peru', lon: -75.02, lat: -9.19 },
  { name: 'United Kingdom', lon: -1.17, lat: 52.36 },
  { name: 'France', lon: 2.21, lat: 46.23 },
  { name: 'Germany', lon: 10.45, lat: 51.17 },
  { name: 'Italy', lon: 12.57, lat: 41.87 },
  { name: 'Spain', lon: -3.75, lat: 40.46 },
  { name: 'Portugal', lon: -8.22, lat: 39.40 },
  { name: 'Netherlands', lon: 5.29, lat: 52.13 },
  { name: 'Belgium', lon: 4.47, lat: 50.50 },
  { name: 'Switzerland', lon: 8.23, lat: 46.82 },
  { name: 'Austria', lon: 14.55, lat: 47.52 },
  { name: 'Poland', lon: 19.15, lat: 51.92 },
  { name: 'Sweden', lon: 18.07, lat: 59.33 },
  { name: 'Norway', lon: 8.47, lat: 60.47 },
  { name: 'Finland', lon: 25.75, lat: 61.92 },
  { name: 'Denmark', lon: 9.50, lat: 56.26 },
  { name: 'Ireland', lon: -8.24, lat: 53.41 },
  { name: 'Czechia', lon: 15.47, lat: 49.82 },
  { name: 'Greece', lon: 21.82, lat: 39.07 },
  { name: 'Turkey', lon: 35.24, lat: 38.96 },
  { name: 'Ukraine', lon: 31.17, lat: 48.38 },
  { name: 'Russia', lon: 37.62, lat: 55.76 },
  { name: 'China', lon: 104.20, lat: 35.86 },
  { name: 'Japan', lon: 138.25, lat: 36.20 },
  { name: 'South Korea', lon: 127.77, lat: 35.91 },
  { name: 'Taiwan', lon: 120.96, lat: 23.70 },
  { name: 'India', lon: 78.96, lat: 20.59 },
  { name: 'Australia', lon: 133.78, lat: -25.27 },
  { name: 'New Zealand', lon: 174.89, lat: -40.90 },
  { name: 'Indonesia', lon: 113.92, lat: -0.79 },
  { name: 'Philippines', lon: 121.77, lat: 12.88 },
  { name: 'Thailand', lon: 100.99, lat: 15.87 },
  { name: 'Vietnam', lon: 108.28, lat: 14.06 },
  { name: 'Egypt', lon: 30.80, lat: 26.82 },
  { name: 'South Africa', lon: 22.94, lat: -30.56 },
  { name: 'Saudi Arabia', lon: 45.08, lat: 23.89 },
  { name: 'Israel', lon: 34.85, lat: 31.05 },
  { name: 'United Arab Emirates', lon: 53.85, lat: 23.42 },
  { name: 'Singapore', lon: 103.82, lat: 1.35 },
  { name: 'Iceland', lon: -19.02, lat: 64.96 },
  { name: 'Hungary', lon: 19.50, lat: 47.16 },
  { name: 'Romania', lon: 24.97, lat: 45.94 },
  { name: 'Bulgaria', lon: 25.49, lat: 42.73 },
  { name: 'Croatia', lon: 15.20, lat: 45.10 },
  { name: 'Serbia', lon: 21.01, lat: 44.02 },
  { name: 'Slovakia', lon: 19.70, lat: 48.67 }
];

function getCountryFromCoords(lon, lat) {
  for (let i = 0; i < COUNTRY_BOUNDING_BOXES.length; i++) {
    const [minLon, minLat, maxLon, maxLat, name] = COUNTRY_BOUNDING_BOXES[i];
    if (lon >= minLon && lon <= maxLon && lat >= minLat && lat <= maxLat) {
      return name;
    }
  }
  let nearestCountry = null;
  let minDist = Infinity;
  for (let i = 0; i < COUNTRY_CENTROIDS.length; i++) {
    const c = COUNTRY_CENTROIDS[i];
    const d = Math.hypot(lon - c.lon, lat - c.lat);
    if (d < minDist) {
      minDist = d;
      nearestCountry = c.name;
    }
  }
  return nearestCountry || 'Earth';
}

function getWikiLanguageCode(wiki) {
  if (!wiki) return 'en';
  const clean = wiki.toLowerCase().replace(/wiki.*$/, '');
  if (clean === 'en' || clean === 'simple') return 'en';
  if (clean === 'zh-classical' || clean === 'zh-yue' || clean === 'zh-min-nan' || clean === 'wuu') return 'zh';
  if (clean === 'bat-smg') return 'lt';
  if (clean === 'fiu-vro') return 'et';
  if (clean === 'roa-rup') return 'ro';
  if (clean === 'nds-nl') return 'nl';
  return clean;
}

function resolveLocationFromCoord(c) {
  if (!c) return 'Geotagged';

  let countryCode = c.country ? c.country.toUpperCase() : null;
  let regionCode = c.region ? c.region.toUpperCase() : null;

  if (!countryCode && regionCode && regionCode.includes('-')) {
    countryCode = regionCode.split('-')[0];
  }

  const countryName = countryCode ? (ISO_COUNTRIES[countryCode] || countryCode) : null;

  if (c.name && countryName && c.name.toLowerCase() !== countryName.toLowerCase()) {
    return `${c.name}, ${countryName}`;
  }
  if (countryName) {
    return countryName;
  }

  return getCountryFromCoords(c.lon, c.lat);
}

// Seed well-known locations so popular edits resolve coordinates and areas immediately
const PRESEEDED_GEO = {
  'eiffel tower': { coords: [2.2945, 48.8584], locationName: 'Paris, France', englishTitle: 'Eiffel Tower', country: 'France' },
  'tokyo': { coords: [139.6917, 35.6895], locationName: 'Tokyo, Japan', englishTitle: 'Tokyo', country: 'Japan' },
  'london': { coords: [-0.1276, 51.5074], locationName: 'London, United Kingdom', englishTitle: 'London', country: 'United Kingdom' },
  'new york city': { coords: [-74.0060, 40.7128], locationName: 'New York, United States', englishTitle: 'New York City', country: 'United States' },
  'paris': { coords: [2.3522, 48.8566], locationName: 'Paris, France', englishTitle: 'Paris', country: 'France' },
  'rome': { coords: [12.4964, 41.9028], locationName: 'Rome, Italy', englishTitle: 'Rome', country: 'Italy' },
  'colosseum': { coords: [12.4922, 41.8902], locationName: 'Rome, Italy', englishTitle: 'Colosseum', country: 'Italy' },
  'berlin': { coords: [13.4050, 52.5200], locationName: 'Berlin, Germany', englishTitle: 'Berlin', country: 'Germany' },
  'sydney': { coords: [151.2093, -33.8688], locationName: 'Sydney, Australia', englishTitle: 'Sydney', country: 'Australia' },
  'kyoto': { coords: [135.7681, 35.0116], locationName: 'Kyoto, Japan', englishTitle: 'Kyoto', country: 'Japan' },
  'taj mahal': { coords: [78.0421, 27.1751], locationName: 'Agra, India', englishTitle: 'Taj Mahal', country: 'India' },
  'great wall of china': { coords: [116.5704, 40.4319], locationName: 'Beijing, China', englishTitle: 'Great Wall of China', country: 'China' },
  'pyramids of giza': { coords: [31.1342, 29.9792], locationName: 'Giza, Egypt', englishTitle: 'Pyramids of Giza', country: 'Egypt' },
  'san francisco': { coords: [-122.4194, 37.7749], locationName: 'California, United States', englishTitle: 'San Francisco', country: 'United States' },
  'los angeles': { coords: [-118.2437, 34.0522], locationName: 'California, United States', englishTitle: 'Los Angeles', country: 'United States' },
  'toronto': { coords: [-79.3832, 43.6532], locationName: 'Ontario, Canada', englishTitle: 'Toronto', country: 'Canada' },
  'madrid': { coords: [-3.7038, 40.4168], locationName: 'Madrid, Spain', englishTitle: 'Madrid', country: 'Spain' },
  'beijing': { coords: [116.4074, 39.9042], locationName: 'Beijing, China', englishTitle: 'Beijing', country: 'China' },
  'cairo': { coords: [31.2357, 30.0444], locationName: 'Cairo, Egypt', englishTitle: 'Cairo', country: 'Egypt' },
  'rio de janeiro': { coords: [-43.1729, -22.9068], locationName: 'Rio de Janeiro, Brazil', englishTitle: 'Rio de Janeiro', country: 'Brazil' },
  'buenos aires': { coords: [-58.3816, -34.6037], locationName: 'Buenos Aires, Argentina', englishTitle: 'Buenos Aires', country: 'Argentina' },
  'moscow': { coords: [37.6173, 55.7558], locationName: 'Moscow, Russia', englishTitle: 'Moscow', country: 'Russia' },
  'athens': { coords: [23.7275, 37.9838], locationName: 'Athens, Greece', englishTitle: 'Athens', country: 'Greece' },
  'istanbul': { coords: [28.9784, 41.0082], locationName: 'Istanbul, Turkey', englishTitle: 'Istanbul', country: 'Turkey' },
  'singapore': { coords: [103.8198, 1.3521], locationName: 'Singapore', englishTitle: 'Singapore', country: 'Singapore' },
  'seoul': { coords: [126.9780, 37.5665], locationName: 'Seoul, South Korea', englishTitle: 'Seoul', country: 'South Korea' },
  'amsterdam': { coords: [4.9041, 52.3676], locationName: 'Amsterdam, Netherlands', englishTitle: 'Amsterdam', country: 'Netherlands' },
  'vienna': { coords: [16.3738, 48.2082], locationName: 'Vienna, Austria', englishTitle: 'Vienna', country: 'Austria' },
  'warsaw': { coords: [21.0122, 52.2297], locationName: 'Warsaw, Poland', englishTitle: 'Warsaw', country: 'Poland' },
  'stockholm': { coords: [18.0686, 59.3293], locationName: 'Stockholm, Sweden', englishTitle: 'Stockholm', country: 'Sweden' }
};

for (const [k, v] of Object.entries(PRESEEDED_GEO)) {
  STATE.articleCache.set(k, v);
}

// Regional language centroids for editors without exposed IP
const WIKI_CENTROIDS = {
  enwiki: [[-98.5795, 39.8283], [-1.1743, 52.3555], [133.7751, -25.2744], [-106.3468, 56.1304]],
  dewiki: [[10.4515, 51.1657], [14.5501, 47.5162], [8.2275, 46.8182]],
  frwiki: [[2.2137, 46.2276], [-71.2082, 46.8139], [4.4699, 50.5039]],
  jawiki: [[138.2529, 36.2048]],
  eswiki: [[-3.7492, 40.4637], [-102.5528, 23.6345], [-63.6167, -38.4161], [-74.2973, 4.5709]],
  itwiki: [[12.5674, 41.8719]],
  ruwiki: [[37.6173, 55.7558], [82.9357, 55.0084]],
  zhwiki: [[104.1954, 35.8617], [120.9605, 23.6978], [114.1694, 22.3193]],
  ptwiki: [[-51.9253, -14.2350], [-8.2245, 39.3999]],
  nlwiki: [[5.2913, 52.1326], [4.4699, 50.5039]],
  plwiki: [[19.1451, 51.9194]],
  arwiki: [[45.0792, 23.8859], [31.2357, 30.0444], [55.2708, 25.2048]],
  kowiki: [[127.7669, 35.9078]],
  ukwiki: [[31.1656, 48.3794]],
  viwiki: [[108.2772, 14.0583]],
  svwiki: [[18.0686, 59.3293]],
  hewiki: [[34.8516, 31.0461]],
  idwiki: [[113.9213, -0.7893]],
  trwiki: [[35.2433, 38.9637]],
  hiwiki: [[78.9629, 20.5937]],
  elwiki: [[21.8243, 39.0742]],
  cawiki: [[2.1734, 41.3851]],
  fawiki: [[53.6880, 32.4279]],
  nowiki: [[8.4689, 60.4720]],
  fiwiki: [[25.7482, 61.9241]],
  cswiki: [[15.4730, 49.8175]],
  huwiki: [[19.5033, 47.1625]],
  rowiki: [[24.9668, 45.9432]],
  thwiki: [[100.9925, 15.8700]]
};

// ==========================================
// 2. AUDIO SYNTHESIZER (WEB AUDIO API)
// ==========================================
class AudioEngine {
  constructor() {
    this.ctx = null;
    this.masterGain = null;
    this.scale = [261.63, 293.66, 329.63, 392.00, 440.00, 523.25, 587.33, 659.25, 783.99, 880.00, 1046.50];
    this.lastToneTime = 0;
  }

  init() {
    try {
      if (!this.ctx) {
        const AudioContext = window.AudioContext || window.webkitAudioContext;
        if (AudioContext) {
          this.ctx = new AudioContext();
          this.masterGain = this.ctx.createGain();
          this.masterGain.gain.setValueAtTime(0.75, this.ctx.currentTime);
          this.masterGain.connect(this.ctx.destination);
        }
      }
      if (this.ctx && this.ctx.state === 'suspended') {
        this.ctx.resume().catch(() => {});
      }
    } catch (err) {
      console.warn('AudioContext init error:', err);
    }
  }

  _playTone(freq, type = 'sine', peakVolume = 0.25, duration = 0.65) {
    if (!STATE.audioEnabled) return;
    this.init();
    if (!this.ctx) return;
    if (this.ctx.state === 'suspended') {
      this.ctx.resume().catch(() => {});
      return;
    }
    if (this.ctx.state !== 'running') return;

    try {
      const now = this.ctx.currentTime;
      const osc = this.ctx.createOscillator();
      const gain = this.ctx.createGain();

      osc.type = type;
      osc.frequency.setValueAtTime(freq, now);

      gain.gain.setValueAtTime(0.0001, now);
      gain.gain.linearRampToValueAtTime(peakVolume, now + 0.015);
      gain.gain.exponentialRampToValueAtTime(0.0001, now + duration);

      osc.connect(gain);
      gain.connect(this.masterGain || this.ctx.destination);

      osc.start(now);
      osc.stop(now + duration + 0.05);
    } catch (_) {}
  }

  playConfirmationTone() {
    this.init();
    if (!this.ctx) return;
    const play = () => {
      this._playTone(523.25, 'sine', 0.28, 0.45);
      setTimeout(() => {
        this._playTone(659.25, 'sine', 0.24, 0.45);
      }, 70);
    };

    if (this.ctx.state === 'suspended') {
      this.ctx.resume().then(play).catch(() => {});
    } else {
      play();
    }
  }

  playEditTone(diff) {
    if (!STATE.audioEnabled) return;
    this.init();
    if (!this.ctx) return;
    if (this.ctx.state === 'suspended') {
      this.ctx.resume().catch(() => {});
    }
    if (this.ctx.state !== 'running') return;

    const now = this.ctx.currentTime;
    if (this.lastToneTime >= 0 && now - this.lastToneTime < 0.04) return;
    this.lastToneTime = now;

    const absDiff = Math.abs(diff);
    let noteIndex = Math.floor(Math.max(0, 10 - Math.min(10, Math.log2(absDiff + 1))));
    const freq = this.scale[noteIndex % this.scale.length] || 440;

    const type = diff >= 0 ? 'sine' : 'triangle';
    const vol = diff >= 0 ? 0.25 : 0.20;
    const dur = diff >= 0 ? 0.8 : 0.55;

    this._playTone(freq, type, vol, dur);
  }

  playArrivalChime() {
    if (!STATE.audioEnabled) return;
    this.init();
    if (!this.ctx) return;
    if (this.ctx.state === 'suspended') {
      this.ctx.resume().catch(() => {});
    }
    if (this.ctx.state !== 'running') return;

    this._playTone(880, 'sine', 0.20, 0.35);
    setTimeout(() => {
      this._playTone(1320, 'sine', 0.16, 0.4);
    }, 60);
  }
}

const audio = new AudioEngine();

// Silently resume audio on any user interaction (panning map, clicking, typing, scrolling)
const silentlyResumeAudio = () => {
  if (STATE.audioEnabled) {
    if (!audio.ctx) {
      audio.init();
    }
    if (audio.ctx && audio.ctx.state === 'suspended') {
      audio.ctx.resume().catch(() => {});
    }
  }
};
['pointerdown', 'mousedown', 'keydown', 'touchstart', 'wheel'].forEach(evt => {
  window.addEventListener(evt, silentlyResumeAudio, { passive: true, capture: true });
});

function setAudioEnabled(enabled, playTestTone = false) {
  STATE.audioEnabled = Boolean(enabled);

  const btnAudio = document.getElementById('btn-audio');
  if (btnAudio) {
    btnAudio.classList.toggle('active', STATE.audioEnabled);
    btnAudio.title = STATE.audioEnabled
      ? 'Mute Ambient Audio Synth (Hotkey: M)'
      : 'Enable Ambient Audio Synth (Hotkey: M)';
    if (STATE.audioEnabled) {
      btnAudio.innerHTML = `
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
          <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"></polygon>
          <path d="M19.07 4.93a10 10 0 0 1 0 14.14M15.54 8.46a5 5 0 0 1 0 7.07"></path>
        </svg>
      `;
    } else {
      btnAudio.innerHTML = `
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
          <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"></polygon>
          <line x1="23" y1="9" x2="17" y2="15"></line>
          <line x1="17" y1="9" x2="23" y2="15"></line>
        </svg>
      `;
    }
    const mobileLabel = document.createElement('span');
    mobileLabel.className = 'mobile-only';
    mobileLabel.textContent = 'Sound';
    btnAudio.append(mobileLabel);
  }

  if (STATE.audioEnabled) {
    audio.init();
    if (audio.masterGain && audio.ctx) {
      audio.masterGain.gain.setValueAtTime(0.75, audio.ctx.currentTime);
    }
    if (audio.ctx && audio.ctx.state === 'suspended') {
      audio.ctx.resume().then(() => {
        if (playTestTone) audio.playConfirmationTone();
      }).catch(() => {});
    } else if (playTestTone) {
      audio.playConfirmationTone();
    }
  } else {
    if (audio.masterGain && audio.ctx) {
      audio.masterGain.gain.setValueAtTime(0, audio.ctx.currentTime);
    }
  }
}

// ==========================================
// 3. MAP INITIALIZATION & RENDERING
// ==========================================
function getHomeMapView() {
  return {
    center: [28, 20],
    zoom: 1.72,
    pitch: STATE.view3D ? 50 : 0,
    bearing: STATE.view3D ? -18 : 0,
    offset: [window.innerWidth > 768 ? Math.min(170, window.innerWidth * 0.12) : 0, 0]
  };
}

// Extend Antarctica's land color beyond the southern Mercator edge only.
// Clip against the projected edge so the extension follows rotation and tilt.
function updateSouthMapBackground() {
  const map = STATE.map;
  if (!map) return;
  updateSouthMapColor();
  let backdrop = document.getElementById('map-south-background');
  if (!backdrop) {
    backdrop = document.createElement('div');
    backdrop.id = 'map-south-background';
    backdrop.setAttribute('aria-hidden', 'true');
    map.getContainer().appendChild(backdrop);
  }
  // Perspective division flips points behind the camera onto the screen.
  // Never use those points to clip an overlay: the south half-plane can
  // otherwise become the entire viewport when zooming into a tilted map.
  const emptyClip = 'polygon(0 0, 0 0, 0 0)';
  const lng = map.getCenter().lng;
  const matrix = STATE.effectsMatrix;
  const references = [[lng - 1, -85.0511287798066], [lng + 1, -85.0511287798066], [lng, -84]];
  if (!matrix || references.some(point => {
    const coord = maplibregl.MercatorCoordinate.fromLngLat(point);
    const w = matrix[3] * coord.x + matrix[7] * coord.y + matrix[15];
    return !Number.isFinite(w) || w <= 0.000001;
  })) {
    backdrop.style.clipPath = emptyClip;
    return;
  }
  const a = map.project([lng - 1, -85.0511287798066]);
  const b = map.project([lng + 1, -85.0511287798066]);
  const north = map.project([lng, -84]);
  if ([a, b, north].some(point => !Number.isFinite(point.x) || !Number.isFinite(point.y))) {
    backdrop.style.clipPath = emptyClip;
    return;
  }
  const cross = p => (b.x - a.x) * (p.y - a.y) - (b.y - a.y) * (p.x - a.x);
  const sign = Math.sign(cross(north)) || 1;
  const distance = p => -sign * cross(p);
  const width = map.getContainer().clientWidth;
  const height = map.getContainer().clientHeight;
  const corners = [{ x: 0, y: 0 }, { x: width, y: 0 }, { x: width, y: height }, { x: 0, y: height }];
  const polygon = [];
  for (let i = 0; i < corners.length; i++) {
    const start = corners[i];
    const end = corners[(i + 1) % corners.length];
    const ds = distance(start);
    const de = distance(end);
    if (ds >= 0) polygon.push(start);
    if ((ds >= 0) !== (de >= 0)) {
      const t = ds / (ds - de);
      polygon.push({ x: start.x + (end.x - start.x) * t, y: start.y + (end.y - start.y) * t });
    }
  }
  backdrop.style.clipPath = polygon.length >= 3
    ? `polygon(${polygon.map(p => `${p.x}px ${p.y}px`).join(',')})`
    : 'polygon(0 0, 0 0, 0 0)';
}

// Antarctica is painted by the glacier layer over the base land colour.
// Its opacity changes with zoom, so the extension must use the same blend.
let southMapColorLayers = [];
function updateSouthMapColor(styleLayers = null) {
  const map = STATE.map;
  if (styleLayers) southMapColorLayers = styleLayers;
  const layers = southMapColorLayers;
  const base = layers.find(layer => layer.type === 'background')?.paint?.['background-color'];
  const land = typeof base === 'string' ? base : 'rgb(12,12,12)';
  const glacier = layers.find(layer => layer.id === 'landcover_glacier');
  const zoom = map?.getZoom() || 0;
  let color = land;
  if (glacier && zoom >= (glacier.minzoom ?? 0) && zoom < (glacier.maxzoom ?? Infinity)
      && glacier.layout?.visibility !== 'none' && typeof glacier.paint?.['fill-color'] === 'string') {
    const value = glacier.paint['fill-opacity'] ?? 1;
    let opacity = typeof value === 'number' ? value : null;
    if (Array.isArray(value) && value[0] === 'interpolate' && value[1]?.[0] === 'linear'
        && value[2]?.[0] === 'zoom') {
      opacity = value[value.length - 1];
      if (zoom <= value[3]) opacity = value[4];
      else for (let i = 5; i < value.length; i += 2) {
        if (zoom <= value[i]) {
          const t = (zoom - value[i - 2]) / (value[i] - value[i - 2]);
          opacity = value[i - 1] + t * (value[i + 1] - value[i - 1]);
          break;
        }
      }
    }
    if (Number.isFinite(opacity)) {
      color = `color-mix(in srgb, ${glacier.paint['fill-color']} ${Math.max(0, Math.min(1, opacity)) * 100}%, ${land})`;
    }
  }
  const root = document.documentElement.style;
  if (root.getPropertyValue('--bg-map-south') !== color) root.setProperty('--bg-map-south', color);
}

function updateBackgroundFromLoadedStyle(preferredBg = null) {
  let bg = preferredBg;
  if (!bg && STATE.map) {
    try {
      const style = STATE.map.getStyle();
      if (style && style.layers) {
        // 1. Prioritize primary water/ocean fill layer since oceans touch the map boundaries
        const waterLayer = style.layers.find(l =>
          (l.id === 'water' || l['source-layer'] === 'water') &&
          l.type === 'fill' &&
          l.paint && l.paint['fill-color']
        );
        if (waterLayer && typeof waterLayer.paint['fill-color'] === 'string') {
          bg = waterLayer.paint['fill-color'];
        } else {
          // 2. Fallback to background layer
          const bgLayer = style.layers.find(l => l.type === 'background');
          if (bgLayer && bgLayer.paint && bgLayer.paint['background-color']) {
            bg = bgLayer.paint['background-color'];
          }
        }
      }
    } catch {
      // Graceful fallback
    }
  }

  if (!bg) {
    const currentKey = STATE.currentStyle || 'dark';
    bg = CONFIG.styles[currentKey]?.bgColor || 'rgb(27, 27, 29)';
  }

  // Set the background on root HTML and body elements
  document.documentElement.style.backgroundColor = bg;
  document.body.style.backgroundColor = bg;
  document.documentElement.style.setProperty('--bg-map', bg);
  updateSouthMapColor(STATE.map?.getStyle()?.layers || []);

  const mapContainer = document.getElementById('map-container');
  if (mapContainer) {
    mapContainer.style.backgroundColor = bg;
  }

  // Set native MapLibre Sky & Horizon to match the exact background color without atmospheric haze
  if (STATE.map && typeof STATE.map.setSky === 'function') {
    try {
      STATE.map.setSky({
        'sky-color': bg,
        'horizon-color': bg,
        'fog-color': bg,
        'fog-ground-blend': 0,
        'atmosphere-blend': 0
      });
    } catch {
      // Graceful fallback if sky not supported
    }
  }
}

function initMap() {
  const defaultKey = CONFIG.defaultStyle || 'dark';
  STATE.currentStyle = defaultKey;
  const initialStyle = CONFIG.styles[defaultKey];

  // Set the background color immediately on load
  updateBackgroundFromLoadedStyle(initialStyle.bgColor);

  const map = new maplibregl.Map({
    container: 'map-container',
    style: initialStyle.url,
    center: [28, 20],
    zoom: 1.72,
    pitch: 50,
    bearing: -18,
    attributionControl: false
  });

  const attribControl = new maplibregl.AttributionControl({
    compact: true,
    customAttribution: '© <a href="https://openfreemap.org" target="_blank">OpenFreeMap</a> © <a href="https://www.openstreetmap.org/copyright" target="_blank">OSM</a>'
  });
  map.addControl(attribControl, 'bottom-left');

  // Ensure attribution starts retracted by default
  const retractAttribution = () => {
    const attribEl = document.querySelector('.maplibregl-ctrl-attrib');
    if (attribEl) {
      attribEl.removeAttribute('open');
      attribEl.classList.remove('maplibregl-compact-show');
      attribEl.classList.add('maplibregl-compact');
    }
  };
  retractAttribution();
  map.on('load', retractAttribution);
  // Keep an explicitly opened attribution readable through viewport and tile updates.

  STATE.map = map;
  map.easeTo({ ...getHomeMapView(), duration: 0 });
  updateSouthMapBackground();
  map.on('render', updateSouthMapBackground);

  // Satisfy any vector style requesting missing sprites (e.g. circle-11) with transparent fallback
  map.on('styleimagemissing', (e) => {
    const id = e.id;
    if (!map.hasImage(id)) {
      map.addImage(id, { width: 1, height: 1, data: new Uint8Array(4) });
    }
  });

  // Absorb benign tile 404s without polluting the console
  map.on('error', (e) => {
    if (e && e.error && (e.error.status === 404 || String(e.error.message).includes('404'))) return;
  });

  map.on('style.load', () => {
    updateBackgroundFromLoadedStyle();
    STATE.effectsMatrix = null;
    map.addLayer({
      id: 'effects-camera',
      type: 'custom',
      renderingMode: '3d',
      render(gl, matrix) {
        STATE.effectsMatrix = matrix.slice();
        reprojectAllCanvasElements();
        wakeRenderLoop();
      }
    });
  });

  map.on('load', () => {
    updateBackgroundFromLoadedStyle();
    initCanvas();
    initEventStream();
    startAnimationLoop();
  });

  map.on('move', () => {
    reprojectAllCanvasElements();
    wakeRenderLoop();
  });

  map.on('resize', resizeCanvas);
}

function setMapStyle(styleKey) {
  const styleEntry = CONFIG.styles[styleKey];
  if (!STATE.map || !styleEntry) return;

  STATE.currentStyle = styleKey;

  // Immediately apply the new background color to prevent flash
  updateBackgroundFromLoadedStyle(styleEntry.bgColor);

  STATE.map.setStyle(styleEntry.url);

  document.querySelectorAll('.theme-btn').forEach(btn => btn.classList.remove('active'));
  const activeBtn = document.getElementById(`btn-style-${styleKey}`);
  if (activeBtn) activeBtn.classList.add('active');
}

// ==========================================
// 4. CANVAS OVERLAY & PRE-COMPUTED GEODESICS
// ==========================================
function initProjectileSprites() {
  if (STATE.projectileSprites) return;
  STATE.projectileSprites = {};

  const configs = [
    { key: 'green', halo: 'rgba(16, 185, 129, 0.45)', core: '#10b981', haloR: 6.0, coreR: 3.2, nucleusR: 1.7 },
    { key: 'red', halo: 'rgba(244, 63, 94, 0.45)', core: '#f43f5e', haloR: 6.0, coreR: 3.2, nucleusR: 1.7 },
    { key: 'cyan', halo: 'rgba(0, 240, 255, 0.45)', core: '#00f0ff', haloR: 8.5, coreR: 4.4, nucleusR: 2.4 }
  ];

  configs.forEach(({ key, halo, core, haloR, coreR, nucleusR }) => {
    const size = 32;
    const c = document.createElement('canvas');
    c.width = size;
    c.height = size;
    const ctx = c.getContext('2d');
    const cx = size / 2;
    const cy = size / 2;

    // Stage 1: Soft radiant atmospheric halo
    ctx.beginPath();
    ctx.arc(cx, cy, haloR, 0, 6.283);
    ctx.fillStyle = halo;
    ctx.fill();

    // Stage 2: Concentrated plasma core
    ctx.beginPath();
    ctx.arc(cx, cy, coreR, 0, 6.283);
    ctx.fillStyle = core;
    ctx.fill();

    // Stage 3: White-hot projectile nucleus
    ctx.beginPath();
    ctx.arc(cx, cy, nucleusR, 0, 6.283);
    ctx.fillStyle = '#ffffff';
    ctx.fill();

    STATE.projectileSprites[key] = { canvas: c, size: size, half: size / 2 };
  });
}

// Use the same Mercator-to-clip matrix as the map, including perspective and altitude.
function projectEffectPoint(coord) {
  const m = STATE.effectsMatrix;
  if (!m) return STATE.map.project(coord.toLngLat());
  const w = m[3] * coord.x + m[7] * coord.y + m[11] * coord.z + m[15];
  if (w <= 0) return { x: -100000, y: -100000 };
  return {
    x: (1 + (m[0] * coord.x + m[4] * coord.y + m[8] * coord.z + m[12]) / w) * STATE.map.getCanvas().clientWidth / 2,
    y: (1 - (m[1] * coord.x + m[5] * coord.y + m[9] * coord.z + m[13]) / w) * STATE.map.getCanvas().clientHeight / 2
  };
}

function projectArcWaypoints(arc) {
  const tilted = STATE.map.getPitch() > 0.01 && STATE.effectsMatrix;
  arc.projectedAltitude = !!tilted;
  for (let j = 0; j < arc.waypoints.length; j++) {
    const coord = maplibregl.MercatorCoordinate.fromLngLat(arc.waypoints[j]);
    coord.z = tilted ? Math.sin(j / (arc.waypoints.length - 1) * Math.PI) * arc.worldHeight : 0;
    const sp = tilted ? projectEffectPoint(coord) : STATE.map.project(arc.waypoints[j]);
    arc.screenWaypoints[j * 2] = sp.x;
    arc.screenWaypoints[j * 2 + 1] = sp.y;
  }
}

function reprojectAllCanvasElements() {
  if (!STATE.map) return;
  for (let i = 0; i < STATE.arcs.length; i++) {
    const arc = STATE.arcs[i];
    const wps = arc.waypoints;
    if (!arc.screenWaypoints || arc.screenWaypoints.length !== wps.length * 2) {
      arc.screenWaypoints = new Float64Array(wps.length * 2);
    }
    projectArcWaypoints(arc);
  }
  for (let i = 0; i < STATE.shockwaves.length; i++) {
    const sw = STATE.shockwaves[i];
    sw.screenCoords = STATE.map.project(sw.coords);
  }
}

function initCanvas() {
  const canvas = document.getElementById('synapse-canvas');
  STATE.canvas = canvas;
  STATE.ctx = canvas.getContext('2d', { alpha: true });
  initProjectileSprites();
  resizeCanvas();
}

function resizeCanvas() {
  if (!STATE.canvas) return;
  const w = window.innerWidth;
  const h = window.innerHeight;
  STATE.dpr = window.devicePixelRatio || 1;

  STATE.canvas.width = w * STATE.dpr;
  STATE.canvas.height = h * STATE.dpr;
  STATE.canvas.style.width = `${w}px`;
  STATE.canvas.style.height = `${h}px`;

  STATE.ctx.setTransform(STATE.dpr, 0, 0, STATE.dpr, 0, 0);
  reprojectAllCanvasElements();
  wakeRenderLoop();
}

// Pre-compute N great-circle waypoints with continuous antimeridian continuity
function precomputeArcWaypoints(p1, p2, count = 32) {
  let lon1 = p1[0];
  let lat1 = p1[1] * Math.PI / 180;
  let lon2 = p2[0];
  let lat2 = p2[1] * Math.PI / 180;

  // Center lon1 relative to map center so the arc renders on the most visible world copy
  if (STATE.map) {
    const centerLng = STATE.map.getCenter().lng;
    while (lon1 - centerLng > 180) lon1 -= 360;
    while (lon1 - centerLng < -180) lon1 += 360;
  }

  // Shortest longitudinal delta across the globe (e.g. crossing Pacific if shorter)
  let dLonDeg = lon2 - lon1;
  while (dLonDeg > 180) dLonDeg -= 360;
  while (dLonDeg < -180) dLonDeg += 360;

  // Continuous target longitude without antimeridian modulo wrap
  lon2 = lon1 + dLonDeg;

  const radLon1 = lon1 * Math.PI / 180;
  const radLon2 = lon2 * Math.PI / 180;
  const radDLon = dLonDeg * Math.PI / 180;

  const cosD = Math.sin(lat1) * Math.sin(lat2) + Math.cos(lat1) * Math.cos(lat2) * Math.cos(radDLon);
  const d = Math.acos(Math.max(-1, Math.min(1, cosD)));

  const waypoints = new Array(count);

  if (isNaN(d) || d < 0.001) {
    for (let i = 0; i < count; i++) {
      const t = i / (count - 1);
      waypoints[i] = [lon1 + (lon2 - lon1) * t, (lat1 + (lat2 - lat1) * t) * 180 / Math.PI];
    }
    return waypoints;
  }

  const sinD = Math.sin(d);
  const cosLat1 = Math.cos(lat1);
  const cosLat2 = Math.cos(lat2);
  const sinLat1 = Math.sin(lat1);
  const sinLat2 = Math.sin(lat2);

  for (let i = 0; i < count; i++) {
    const t = i / (count - 1);
    const a = Math.sin((1 - t) * d) / sinD;
    const b = Math.sin(t * d) / sinD;

    const x = a * cosLat1 * Math.cos(radLon1) + b * cosLat2 * Math.cos(radLon2);
    const y = a * cosLat1 * Math.sin(radLon1) + b * cosLat2 * Math.sin(radLon2);
    const z = a * sinLat1 + b * sinLat2;

    const lat = Math.atan2(z, Math.sqrt(x * x + y * y));
    const curRadLon = Math.atan2(y, x);
    let curDegLon = curRadLon * 180 / Math.PI;

    // Shift to be continuous with lon1 and lon2
    while (curDegLon - lon1 > 180) curDegLon -= 360;
    while (curDegLon - lon1 < -180) curDegLon += 360;

    if (dLonDeg > 0 && curDegLon < lon1 - 0.01) curDegLon += 360;
    else if (dLonDeg < 0 && curDegLon > lon1 + 0.01) curDegLon -= 360;

    waypoints[i] = [curDegLon, lat * 180 / Math.PI];
  }

  // Ensure exact endpoints
  waypoints[0] = [lon1, p1[1]];
  waypoints[count - 1] = [lon2, p2[1]];

  return waypoints;
}

// Calculate Haversine Distance in Kilometers (properly handles antimeridian crossing)
function haversineDistanceKm(p1, p2) {
  if (!p1 || !p2) return 0;
  const R = 6371;
  const dLat = (p2[1] - p1[1]) * Math.PI / 180;
  let dLonDeg = p2[0] - p1[0];
  while (dLonDeg > 180) dLonDeg -= 360;
  while (dLonDeg < -180) dLonDeg += 360;
  const dLon = dLonDeg * Math.PI / 180;

  const a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
            Math.cos(p1[1] * Math.PI / 180) * Math.cos(p2[1] * Math.PI / 180) *
            Math.sin(dLon / 2) * Math.sin(dLon / 2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return R * c;
}

// Calculate great-circle spherical midpoint between two coordinates [lon, lat]
function getGreatCircleMidpoint(p1, p2) {
  let lon1 = p1[0];
  let lat1 = p1[1] * Math.PI / 180;
  let lon2 = p2[0];
  let lat2 = p2[1] * Math.PI / 180;

  let dLonDeg = lon2 - lon1;
  while (dLonDeg > 180) dLonDeg -= 360;
  while (dLonDeg < -180) dLonDeg += 360;
  lon2 = lon1 + dLonDeg;

  const radLon1 = lon1 * Math.PI / 180;
  const radLon2 = lon2 * Math.PI / 180;
  const radDLon = dLonDeg * Math.PI / 180;

  const cosD = Math.sin(lat1) * Math.sin(lat2) + Math.cos(lat1) * Math.cos(lat2) * Math.cos(radDLon);
  const d = Math.acos(Math.max(-1, Math.min(1, cosD)));

  if (isNaN(d) || d < 0.001) {
    return [(p1[0] + p2[0]) / 2, (p1[1] + p2[1]) / 2];
  }

  const sinD = Math.sin(d);
  const a = Math.sin(0.5 * d) / sinD;
  const b = Math.sin(0.5 * d) / sinD;

  const x = a * Math.cos(lat1) * Math.cos(radLon1) + b * Math.cos(lat2) * Math.cos(radLon2);
  const y = a * Math.cos(lat1) * Math.sin(radLon1) + b * Math.cos(lat2) * Math.sin(radLon2);
  const z = a * Math.sin(lat1) + b * Math.sin(lat2);

  const midLat = Math.atan2(z, Math.sqrt(x * x + y * y)) * 180 / Math.PI;
  const midRadLon = Math.atan2(y, x);
  let midDegLon = midRadLon * 180 / Math.PI;

  while (midDegLon - lon1 > 180) midDegLon -= 360;
  while (midDegLon - lon1 < -180) midDegLon += 360;
  if (dLonDeg > 0 && midDegLon < lon1 - 0.01) midDegLon += 360;
  else if (dLonDeg < 0 && midDegLon > lon1 + 0.01) midDegLon -= 360;

  while (midDegLon > 180) midDegLon -= 360;
  while (midDegLon < -180) midDegLon += 360;

  return [midDegLon, midLat];
}

// Calculate optimal camera zoom level to comfortably frame both points
function getFitZoomForDistance(distKm) {
  if (distKm > 11000) return 1.8;
  if (distKm > 7500) return 2.3;
  if (distKm > 4500) return 2.9;
  if (distKm > 2500) return 3.5;
  if (distKm > 1200) return 4.2;
  if (distKm > 500) return 5.0;
  return 5.8;
}

// Calculate dynamic left viewport padding so focused regions appear on the unobstructed right side of the screen
function getViewportPadding() {
  if (mobileUI.enabled) {
    const sheet = document.getElementById(mobileUI.panel === 'inspector' ? 'inspector-panel' : mobileUI.panel === 'scoreboard' ? 'scoreboard-panel' : 'activity-drawer');
    const header = document.querySelector('.top-header').getBoundingClientRect();
    const top = Math.ceil(header.bottom + 12);
    const bottom = Math.min(window.innerHeight - top - 48, window.innerHeight - sheet.getBoundingClientRect().top + 12);
    return { left: 20, right: 20, top, bottom: Math.max(0, Math.ceil(bottom)) };
  }
  const isDrawerOpen = !STATE.feedCollapsed;
  const inspectorPanel = document.getElementById('inspector-panel');
  const isInspectorOpen = inspectorPanel && inspectorPanel.style.display !== 'none';
  const width = window.innerWidth;

  let leftPadding = 40;
  if (isDrawerOpen && isInspectorOpen) {
    // Both drawer (350px) and inspector panel (380px) are displayed on the left (~760px)
    leftPadding = Math.min(Math.max(420, width * 0.52), 780);
  } else if (isDrawerOpen) {
    leftPadding = Math.min(Math.max(320, width * 0.35), 420);
  } else if (isInspectorOpen) {
    leftPadding = Math.min(Math.max(340, width * 0.38), 440);
  }

  return {
    left: Math.round(leftPadding),
    right: 60,
    top: 90,
    bottom: 90
  };
}

// Center map focusing on the unobstructed right side of the screen
function focusSelectedItem(item) {
  if (!STATE.map || !item) return;
  const { originCoords, targetCoords } = item;
  const padding = getViewportPadding();

  if (originCoords && targetCoords) {
    const midPoint = getGreatCircleMidpoint(originCoords, targetCoords);
    const distKm = haversineDistanceKm(originCoords, targetCoords);
    const zoom = Math.max(1.5, getFitZoomForDistance(distKm) - 0.4);

    STATE.map.flyTo({
      center: midPoint,
      zoom: zoom,
      padding: padding,
      pitch: STATE.view3D ? 45 : 20,
      duration: 1800
    });
  } else {
    const dest = targetCoords || originCoords;
    if (dest) {
      STATE.map.flyTo({
        center: dest,
        zoom: targetCoords ? 5.5 : 3.8,
        padding: padding,
        pitch: STATE.view3D ? 48 : 25,
        duration: 1800
      });
    }
  }
}

// Continuous repeating animation loop for selected entry
let selectedAnimationTimer = null;

function playSelectedItemAnimation(item) {
  if (!item || !STATE.selectedItem || STATE.selectedItem !== item) return;
  const { event, diff, originCoords, targetCoords } = item;
  if (STATE.hideBots && event.bot === true) return;

  if (originCoords && targetCoords) {
    // Launch highlighted repeating trajectory arc
    launchArc(originCoords, targetCoords, diff, event.title, event.user, true, item);
  } else if (targetCoords) {
    // Single geolocated target: pulse shockwave and particle burst
    spawnShockwave(targetCoords, diff, event.title, true, event.bot === true);
    const isAdd = diff >= 0;
    spawnParticleBurst(targetCoords, isAdd ? '#10b981' : '#f43f5e', event.bot === true);
    audio.playArrivalChime();

    clearTimeout(selectedAnimationTimer);
    selectedAnimationTimer = setTimeout(() => {
      if (STATE.selectedItem === item) {
        playSelectedItemAnimation(item);
      }
    }, 1800); // shockwave duration (~800ms) + 1000ms delay between landing and starting again
  }
}

function stopSelectedItemAnimation() {
  clearTimeout(selectedAnimationTimer);
  selectedAnimationTimer = null;
  STATE.arcs.forEach(arc => {
    if (arc.isSelectedRepeat) arc.isSelectedRepeat = false;
  });
}

// ==========================================
// 5. HIGH-EFFICIENCY RENDER LOOP & POOLING
// ==========================================
function updateArcStat(count) {
  if (count === STATE.lastReportedArcCount) return;
  STATE.lastReportedArcCount = count;
  const arcStat = document.getElementById('stat-active-arcs');
  if (arcStat) {
    arcStat.innerHTML = `${count} <small style="font-size:10px; color:var(--text-muted)">active</small>`;
  }
}

function wakeRenderLoop() {
  if (!STATE.isRendering) {
    STATE.isRendering = true;
    requestAnimationFrame(renderLoop);
  }
}

function startAnimationLoop() {
  wakeRenderLoop();
}

function renderLoop(now) {
  // If no active elements, clear canvas once and enter sleep mode to save 100% idle GPU/CPU cycles
  if (STATE.arcs.length === 0 && STATE.shockwaves.length === 0 && STATE.particles.length === 0) {
    if (STATE.ctx) {
      STATE.ctx.clearRect(0, 0, window.innerWidth, window.innerHeight);
    }
    STATE.isRendering = false;
    updateArcStat(0);
    return;
  }

  const ctx = STATE.ctx;
  const map = STATE.map;
  const w = window.innerWidth;
  const h = window.innerHeight;

  ctx.clearRect(0, 0, w, h);

  // 1. Render & update arcs (Time-based wall clock, zero frame-rate stutter)
  for (let i = STATE.arcs.length - 1; i >= 0; i--) {
    const arc = STATE.arcs[i];
    if (!arc.startTime) arc.startTime = now;
    arc.progress = (now - arc.startTime) / (arc.duration || 2200);

    if (arc.progress >= 1.0) {
      // Only trigger impact shockwave/sound if it recently arrived
      if (now - arc.startTime < (arc.duration || 2200) + 1200) {
        const impactPoint = arc.targetWp || arc.target;
        spawnShockwave(impactPoint, arc.diff, arc.title, true, arc.isBot);
        spawnParticleBurst(impactPoint, arc.color, arc.isBot);
        audio.playArrivalChime();
      }

      // If this arc is repeating for the currently selected item,
      // wait exactly 1.0 second after landing before starting again!
      if (arc.isSelectedRepeat && arc.itemRef && STATE.selectedItem === arc.itemRef) {
        clearTimeout(selectedAnimationTimer);
        selectedAnimationTimer = setTimeout(() => {
          if (STATE.selectedItem === arc.itemRef) {
            playSelectedItemAnimation(arc.itemRef);
          }
        }, 1000);
      }

      STATE.arcs.splice(i, 1);
      continue;
    }

    renderArcEfficient(ctx, map, arc);
  }

  // 2. Render & update shockwaves (Time-based wall clock)
  for (let i = STATE.shockwaves.length - 1; i >= 0; i--) {
    const sw = STATE.shockwaves[i];
    if (!sw.startTime) sw.startTime = now;
    // `now` is the frame timestamp, which is when the frame began, while a
    // shockwave is stamped with performance.now() when it spawns. Anything
    // spawned after the frame started is therefore briefly in the future, and
    // on a slow frame that gap reaches hundreds of milliseconds. Left negative
    // it drives the radius below zero, and ctx.arc throws on a negative radius
    // and abandons the rest of the frame.
    const elapsed = Math.max(0, now - sw.startTime);
    const progress = elapsed / (sw.duration || 900);

    if (progress >= 1.0) {
      const removed = STATE.shockwaves.splice(i, 1)[0];
      if (removed && STATE.shockwavePool.length < CONFIG.maxShockwaves) {
        STATE.shockwavePool.push(removed);
      }
      continue;
    }

    sw.radius = 4 + progress * (sw.maxRadius - 4);
    sw.alpha = 0.95 * (1.0 - progress);

    renderShockwaveEfficient(ctx, map, sw);
  }

  // 3. Render & update particles (Time-based wall clock, zero allocation)
  for (let i = STATE.particles.length - 1; i >= 0; i--) {
    const p = STATE.particles[i];
    if (!p.startTime) p.startTime = now;
    // Same future-stamp window as the shockwaves above: without the clamp a
    // fresh particle renders with progress below zero.
    const elapsed = Math.max(0, now - p.startTime);
    const progress = elapsed / (p.duration || 800);

    if (progress >= 1.0) {
      const removed = STATE.particles.splice(i, 1)[0];
      if (removed && STATE.particlePool.length < CONFIG.maxParticles) {
        STATE.particlePool.push(removed);
      }
      continue;
    }

    const frames = elapsed / 16.66;
    const tilted = map.getPitch() > 0.01 && STATE.effectsMatrix;
    const position = projectEffectPoint(new maplibregl.MercatorCoordinate(
      p.worldOrigin.x + p.vx * frames * p.worldUnit,
      p.worldOrigin.y + p.vy * frames * p.worldUnit,
      tilted ? Math.sin(progress * Math.PI) * p.lift * p.worldUnit : 0
    ));
    const px = position.x;
    const py = position.y;
    const alpha = 1.0 - progress;

    ctx.beginPath();
    ctx.arc(px, py, p.size, 0, 6.283);
    ctx.fillStyle = p.color;
    ctx.globalAlpha = alpha;
    ctx.fill();
  }

  ctx.globalAlpha = 1.0;
  updateArcStat(STATE.arcs.length);

  requestAnimationFrame(renderLoop);
}

// Exact subpixel arc point interpolation along pre-projected screen waypoints and ballistic altitude
function getArcPointCached(screenWps, numWaypoints, t, arcHeightFactor) {
  const clampedT = Math.max(0, Math.min(1, t));
  const scaled = clampedT * (numWaypoints - 1);
  const idx = Math.min(numWaypoints - 2, Math.floor(scaled));
  const frac = scaled - idx;
  const idxA = idx * 2;
  const idxB = (idx + 1) * 2;
  const curX = screenWps[idxA] + (screenWps[idxB] - screenWps[idxA]) * frac;
  const curY = screenWps[idxA + 1] + (screenWps[idxB + 1] - screenWps[idxA + 1]) * frac;
  return {
    x: curX,
    y: curY - Math.sin(clampedT * Math.PI) * arcHeightFactor
  };
}

// Zero-allocation direct path drawing with dual-pass line glow and pre-rendered photon projectile
function renderArcEfficient(ctx, map, arc) {
  const screenWps = arc.screenWaypoints;
  if (!screenWps) return;
  const numWaypoints = arc.waypoints.length;
  const headT = Math.max(0, Math.min(1, arc.progress));
  const tailT = Math.max(0, headT - 0.28);

  if (headT <= 0.0001) return;

  const arcHeightFactor = arc.projectedAltitude ? 0 : Math.min(180, arc.distancePx * 0.22);
  const opacity = Math.sin(headT * Math.PI) * 0.85 + 0.15;

  // Subpixel head and tail positions along the flight path using cached screen coordinates
  const head = getArcPointCached(screenWps, numWaypoints, headT, arcHeightFactor);
  const tail = getArcPointCached(screenWps, numWaypoints, tailT, arcHeightFactor);

  ctx.beginPath();
  ctx.moveTo(tail.x, tail.y);

  // Trace intermediate precomputed waypoints strictly between tail and head (zero map.project calls!)
  const denom = numWaypoints - 1;
  const firstIntermediate = Math.floor(tailT * denom) + 1;
  const lastIntermediate = Math.ceil(headT * denom) - 1;

  for (let i = firstIntermediate; i <= lastIntermediate; i++) {
    const t = i / denom;
    const sx = screenWps[i * 2];
    const sy = screenWps[i * 2 + 1];
    const archY = sy - Math.sin(t * Math.PI) * arcHeightFactor;
    ctx.lineTo(sx, archY);
  }

  // Terminate stroke strictly at head point (eliminates discrete waypoint leap-ahead flicker)
  ctx.lineTo(head.x, head.y);

  ctx.lineCap = 'round';
  ctx.lineJoin = 'round';

  // Pass 1: Wide semi-transparent atmospheric glow
  ctx.lineWidth = arc.isSelectedRepeat ? 7.2 : 4.8;
  ctx.strokeStyle = arc.isSelectedRepeat ? '#00f0ff' : arc.color;
  ctx.globalAlpha = arc.isSelectedRepeat ? Math.min(1.0, opacity * 0.52) : (opacity * 0.28);
  ctx.stroke();

  // Pass 2: Sharp high-intensity core beam
  ctx.lineWidth = arc.isSelectedRepeat ? 2.6 : 1.8;
  ctx.strokeStyle = arc.isSelectedRepeat ? '#ffffff' : arc.color;
  ctx.globalAlpha = opacity;
  ctx.stroke();

  // Fast pre-rendered hardware-accelerated projectile head sprite blit
  const spriteKey = arc.isSelectedRepeat ? 'cyan' : (arc.diff >= 0 ? 'green' : 'red');
  const sprite = STATE.projectileSprites && STATE.projectileSprites[spriteKey];
  if (sprite) {
    ctx.globalAlpha = opacity;
    ctx.drawImage(sprite.canvas, head.x - sprite.half, head.y - sprite.half);
  }
}

function renderShockwaveEfficient(ctx, map, sw) {
  const p = sw.screenCoords || map.project(sw.coords);
  if (p.x < -60 || p.x > window.innerWidth + 60 || p.y < -60 || p.y > window.innerHeight + 60) return;

  ctx.beginPath();
  if (map.getPitch() > 0.01 && STATE.effectsMatrix) {
    const origin = maplibregl.MercatorCoordinate.fromLngLat(sw.coords);
    const radius = sw.radius * sw.worldUnit;
    for (let i = 0; i <= 48; i++) {
      const angle = i / 48 * Math.PI * 2;
      const point = projectEffectPoint(new maplibregl.MercatorCoordinate(
        origin.x + Math.cos(angle) * radius, origin.y + Math.sin(angle) * radius, 0
      ));
      if (i === 0) ctx.moveTo(point.x, point.y);
      else ctx.lineTo(point.x, point.y);
    }
    ctx.closePath();
  } else {
    ctx.arc(p.x, p.y, sw.radius, 0, 6.283);
  }
  ctx.lineWidth = 1.8;
  ctx.strokeStyle = sw.color;
  ctx.globalAlpha = sw.alpha;
  ctx.stroke();

  if (sw.isArrival && sw.title && sw.alpha > 0.45) {
    ctx.font = '500 11px Inter, sans-serif';
    ctx.fillStyle = '#ffffff';
    ctx.globalAlpha = sw.alpha;
    ctx.textAlign = 'center';
    ctx.fillText(sw.title, p.x, p.y - sw.radius - 6);
  }
}

function spawnShockwave(coords, diff, title, isArrival = false, isBot = false) {
  if (STATE.hideBots && isBot) return;
  if (STATE.shockwaves.length >= CONFIG.maxShockwaves) {
    const recycled = STATE.shockwaves.shift();
    if (recycled && STATE.shockwavePool.length < CONFIG.maxShockwaves) {
      STATE.shockwavePool.push(recycled);
    }
  }

  const isAdd = diff >= 0;
  const color = isArrival ? '#00f0ff' : (isAdd ? '#10b981' : '#f43f5e');
  const maxRadius = Math.min(48, 16 + Math.log2(Math.abs(diff) + 1) * 3);
  const screenPos = STATE.map ? STATE.map.project(coords) : null;

  let sw = STATE.shockwavePool.pop();
  if (!sw) {
    sw = {
      coords: coords,
      screenCoords: screenPos,
      startTime: performance.now(),
      duration: 900,
      radius: 4,
      maxRadius: maxRadius,
      alpha: 0.95,
      color: color,
      title: title,
      isArrival: isArrival
    };
  } else {
    sw.coords = coords;
    sw.screenCoords = screenPos;
    sw.startTime = performance.now();
    sw.duration = 900;
    sw.radius = 4;
    sw.maxRadius = maxRadius;
    sw.alpha = 0.95;
    sw.color = color;
    sw.title = title;
    sw.isArrival = isArrival;
  }

  sw.isBot = isBot;
  sw.worldUnit = 1 / (512 * Math.pow(2, STATE.map.getZoom()));
  STATE.shockwaves.push(sw);
  wakeRenderLoop();
}

function spawnParticleBurst(coords, colorStr, isBot = false) {
  if (STATE.hideBots && isBot) return;
  const p = STATE.map.project(coords);
  const count = 10;
  const now = performance.now();

  for (let i = 0; i < count; i++) {
    if (STATE.particles.length >= CONFIG.maxParticles) {
      const dropped = STATE.particles.shift();
      if (dropped && STATE.particlePool.length < CONFIG.maxParticles) {
        STATE.particlePool.push(dropped);
      }
    }

    const angle = Math.random() * 6.283;
    const speed = 1.0 + Math.random() * 2.5;

    let part = STATE.particlePool.pop();
    if (!part) {
      part = {
        startX: p.x,
        startY: p.y,
        vx: Math.cos(angle) * speed,
        vy: Math.sin(angle) * speed,
        startTime: now,
        duration: 600 + Math.random() * 300,
        size: 1.2 + Math.random() * 1.8,
        color: colorStr
      };
    } else {
      part.startX = p.x;
      part.startY = p.y;
      part.vx = Math.cos(angle) * speed;
      part.vy = Math.sin(angle) * speed;
      part.startTime = now;
      part.duration = 600 + Math.random() * 300;
      part.size = 1.2 + Math.random() * 1.8;
      part.color = colorStr;
    }

    part.isBot = isBot;
    part.worldOrigin = maplibregl.MercatorCoordinate.fromLngLat(coords);
    part.worldUnit = 1 / (512 * Math.pow(2, STATE.map.getZoom()));
    part.lift = 12 + Math.random() * 24;
    STATE.particles.push(part);
  }
  wakeRenderLoop();
}

// ==========================================
// 6. OUTBOUND REQUEST GOVERNOR
// ==========================================
// The recentchange stream fans out across dozens of wikis at once. Without a
// shared budget, one flush turns into one request per wiki, which is what
// trips Wikimedia's anonymous rate limiter. Every outbound call is paced here,
// and a 429/503 parks the whole lane — not just the wiki that returned it,
// since the limit is applied per client IP rather than per wiki.

const HTTP_BACKOFF_MIN = 5000;
const HTTP_BACKOFF_MAX = 120000;
const HTTP_REQUEST_TIMEOUT = 8000;

class RequestGovernor {
  constructor(label, minIntervalMs, maxConcurrent, maxQueued) {
    this.label = label;
    this.minInterval = minIntervalMs;
    this.maxConcurrent = maxConcurrent;
    this.maxQueued = maxQueued;
    this.queue = [];
    this.active = 0;
    this.lastStart = 0;
    this.pausedUntil = 0;
    this.backoffMs = 0;
    this.timer = null;
    this.shedCount = 0;
    this.sentCount = 0;
    this.throttleCount = 0;
  }

  // Resolves with a Response on success, or null when the call was shed,
  // throttled or failed. Null never means "no data" — only "no answer".
  submit(url, init) {
    return new Promise(resolve => {
      // Backpressure: drop the stalest waiting call rather than grow unbounded.
      while (this.queue.length >= this.maxQueued) {
        this.shedCount++;
        this.queue.shift().resolve(null);
      }
      this.queue.push({ url, init, resolve });
      this.kick();
    });
  }

  // Single scheduling entry point. Idempotent and safe to call from anywhere:
  // it always clears any pending wake-up first, so a stale timer handle can
  // never wedge the lane, and always leaves one scheduled while work remains.
  kick() {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.queue.length === 0) return;
    // At capacity — whichever request finishes next will kick() again.
    if (this.active >= this.maxConcurrent) return;

    const now = Date.now();
    const readyAt = Math.max(this.pausedUntil, this.lastStart + this.minInterval);
    if (now < readyAt) {
      this.timer = setTimeout(() => {
        this.timer = null;
        this.kick();
      }, readyAt - now);
      return;
    }

    const job = this.queue.shift();
    this.lastStart = now;
    this.active++;
    this.sentCount++;
    this.run(job);
    this.kick(); // reserve the following slot
  }

  async run(job) {
    let response = null;
    // A stalled request would otherwise hold a concurrency slot forever.
    const abort = new AbortController();
    const killer = setTimeout(() => abort.abort(), HTTP_REQUEST_TIMEOUT);
    try {
      const res = await fetch(job.url, { ...(job.init || {}), signal: abort.signal });
      if (res.status === 429 || res.status === 503) {
        this.throttle(res.headers.get('Retry-After'));
      } else if (res.status >= 500) {
        this.throttle(null);
      } else {
        if (res.ok) {
          // Ease off the brake gradually — one good reply after a 429 is not
          // proof the limiter has forgotten us.
          this.backoffMs = Math.floor(this.backoffMs / 2);
        }
        // A 4xx is a per-request fault, not a rate fault: no lane-wide backoff,
        // and the caller is handed the response so it can tell an error reply
        // apart from never having got one at all.
        response = res;
      }
    } catch {
      // Network failure, CORS failure or timeout — transient, so ease off.
      this.throttle(null);
    }
    clearTimeout(killer);

    this.active--;
    job.resolve(response);
    this.kick();
  }

  throttle(retryAfter) {
    this.throttleCount++;
    let waitMs = 0;
    // Retry-After is usually invisible cross-origin (it is not CORS-safelisted
    // and Wikimedia does not expose it), so the exponential path is the norm.
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds) && seconds > 0) {
      waitMs = Math.min(seconds * 1000, HTTP_BACKOFF_MAX);
    } else if (retryAfter) {
      const at = Date.parse(retryAfter); // Retry-After may be an HTTP-date
      if (!Number.isNaN(at)) waitMs = Math.min(Math.max(at - Date.now(), 0), HTTP_BACKOFF_MAX);
    }

    if (waitMs) {
      this.backoffMs = waitMs;
    } else {
      this.backoffMs = this.backoffMs
        ? Math.min(this.backoffMs * 2, HTTP_BACKOFF_MAX)
        : HTTP_BACKOFF_MIN;
      waitMs = this.backoffMs;
    }

    this.pausedUntil = Math.max(this.pausedUntil, Date.now() + waitMs);
    this.kick();
  }

  stats() {
    return {
      sent: this.sentCount,
      shed: this.shedCount,
      throttled: this.throttleCount,
      queued: this.queue.length,
      active: this.active,
      pausedMs: Math.max(0, this.pausedUntil - Date.now())
    };
  }
}

// ~5 req/s ceiling across every wiki combined, 3 in flight at most.
const wikiApiGovernor = new RequestGovernor('wiki-api', 250, 3, 40);
// freeipapi's free tier allows 60/min; one at a time on 1.5s spacing stays under.
const ipApiGovernor = new RequestGovernor('ip-api', 1500, 1, 8);
// Translation providers throttle harder than Wikimedia does, and toggling
// auto-translate asks for every visible title at once, so it gets its own lane
// instead of going straight to fetch.
const translateGovernor = new RequestGovernor('translate', 350, 2, 30);
const TRANSLATION_CACHE_MAX = 2000;

// ==========================================
// 6b. BATCHED COORDINATE RESOLVER
// ==========================================
function setBoundedMap(map, key, value, maxSize) {
  if (map.size >= maxSize && !map.has(key)) {
    const oldestKey = map.keys().next().value;
    map.delete(oldestKey);
  }
  map.set(key, value);
}

// Clear lookup results on navigation, including pages kept in the back/forward cache.
window.addEventListener('pagehide', () => STATE.articleCache.clear());
window.addEventListener('pageshow', event => {
  if (event.persisted) STATE.articleCache.clear();
});

// Remove the persistent cache used by an earlier release. New results live
// only in STATE.articleCache and disappear when this document is discarded.
// Older open tabs close their database on versionchange, allowing deletion.
try {
  const cleanup = indexedDB.deleteDatabase('icbe-article-cache');
  cleanup.onerror = () => {}; // Disabled browser storage must not affect the map.
} catch { /* IndexedDB may be unavailable. */ }

const API_BATCH_SIZE = 50;         // Action API caps anonymous `titles` at 50
const API_BATCH_MIN_FILL = 8;      // below this a batch is not worth a request yet
const API_BATCH_MAX_AGE = 1200;    // ms a reasonably full batch waits for company
const API_BATCH_TAIL_AGE = 5000;   // ms a nearly empty batch waits before giving up
const API_MAX_PENDING = 500;       // hard ceiling on unflushed titles
const API_TICK_MS = 300;

class CoordinateBatcher {
  constructor() {
    this.pending = new Map(); // sUrl -> { titles: Map<title, cb[]>, oldest: ms }
    this.pendingCount = 0;
    this.timer = null;
  }

  resolve(title, serverUrl, callback) {
    if (!title || typeof title !== 'string') {
      callback(null);
      return;
    }

    // Skip non-article namespaces (e.g. File:, Category:, User:, Talk:, Template:, Data:)
    if (title.includes(':')) {
      callback(null);
      return;
    }

    // Only query standard Wikipedia domains (skip commons.wikimedia.org, wikidata.org, etc.)
    const sUrl = serverUrl || 'https://en.wikipedia.org';
    if (!sUrl.includes('wikipedia.org')) {
      callback(null);
      return;
    }

    const cleanTitle = title.replace(/_/g, ' ').trim();
    const globalKey = cleanTitle.toLowerCase();
    const siteKey = `${sUrl}/${globalKey}`;

    if (STATE.articleCache.has(globalKey)) {
      callback(STATE.articleCache.get(globalKey));
      return;
    }
    if (STATE.articleCache.has(siteKey)) {
      callback(STATE.articleCache.get(siteKey));
      return;
    }

    // Nothing is on screen in a hidden tab, so a lookup buys nothing. Skipping
    // here is what stops a forgotten background tab from quietly working
    // through the firehose for hours.
    if (isMapSuspended()) {
      callback(null);
      return;
    }

    // Backpressure: past the ceiling the stream is outrunning the API budget.
    // Resolve as unlocated rather than queue work we can never spend.
    if (this.pendingCount >= API_MAX_PENDING) {
      callback(null);
      return;
    }

    let batch = this.pending.get(sUrl);
    if (!batch) {
      batch = { titles: new Map(), oldest: Date.now(), inFlight: false };
      this.pending.set(sUrl, batch);
    }

    const cbs = batch.titles.get(cleanTitle);
    if (cbs) {
      cbs.push(callback);
    } else {
      batch.titles.set(cleanTitle, [callback]);
      this.pendingCount++;
    }

    if (batch.titles.size >= API_BATCH_SIZE) {
      this.flushServer(sUrl);
    }
    this.startTicking();
  }

  startTicking() {
    if (this.timer) return;
    this.timer = setInterval(() => this.tick(), API_TICK_MS);
  }

  // Called when the tab is hidden: answer everyone waiting and drop the
  // backlog, so returning to the tab does not fire a stale burst.
  clearPending() {
    for (const batch of this.pending.values()) {
      if (batch.inFlight) continue; // its own completion path owns these
      for (const cbs of batch.titles.values()) {
        for (const cb of cbs) cb(null);
      }
      this.pendingCount -= batch.titles.size;
      batch.titles.clear();
    }
    for (const [sUrl, batch] of Array.from(this.pending.entries())) {
      if (!batch.inFlight && batch.titles.size === 0) this.pending.delete(sUrl);
    }
    if (this.pendingCount < 0) this.pendingCount = 0;
  }

  tick() {
    if (this.pending.size === 0) {
      clearInterval(this.timer);
      this.timer = null;
      return;
    }

    const now = Date.now();
    // Small wikis trickle in one or two titles at a time. Spending a whole
    // request on those is what turns ~30 live wikis into ~30 requests a tick,
    // so a thin batch waits longer for company than a fat one.
    const isReady = (b) => {
      if (b.titles.size >= API_BATCH_SIZE) return true;
      const age = now - b.oldest;
      if (b.titles.size >= API_BATCH_MIN_FILL) return age >= API_BATCH_MAX_AGE;
      return age >= API_BATCH_TAIL_AGE;
    };

    // Fullest batches first — maximises titles resolved per request spent.
    const ready = Array.from(this.pending.entries())
      .filter(([, b]) => !b.inFlight && isReady(b))
      .sort((a, b) => b[1].titles.size - a[1].titles.size);

    for (const [sUrl] of ready) this.flushServer(sUrl);
  }

  async flushServer(sUrl) {
    const batch = this.pending.get(sUrl);
    // One request per wiki at a time. Titles arriving mid-flight join the next
    // batch instead of opening a second lane, so when the API is slow the
    // batches grow rather than the queue.
    if (!batch || batch.inFlight || batch.titles.size === 0) return;
    batch.inFlight = true;

    const titles = Array.from(batch.titles.keys()).slice(0, API_BATCH_SIZE);
    const callbacksMap = new Map();
    for (const t of titles) {
      callbacksMap.set(t, batch.titles.get(t));
      batch.titles.delete(t);
      this.pendingCount--;
    }

    if (batch.titles.size === 0) {
      batch.oldest = Date.now();
    }

    let res = null;
    const encodedTitles = titles.map(t => encodeURIComponent(t)).join('|');
    const url = `${sUrl}/w/api.php?action=query&prop=coordinates|langlinks&lllang=en&coprop=type|name|region|country|globe&titles=${encodedTitles}&format=json&formatversion=2&origin=*`;
    res = await wikiApiGovernor.submit(url);
    if (res && !res.ok) res = null;
    const release = () => {
      batch.inFlight = false;
      if (batch.titles.size === 0 && this.pending.get(sUrl) === batch) {
        this.pending.delete(sUrl);
      }
    };

    // Shed or throttled: answer the callers but leave the cache untouched, so a
    // later edit to the same article can retry once the lane recovers.
    if (!res) {
      release();
      for (const cbs of callbacksMap.values()) {
        for (const cb of cbs) cb(null);
      }
      return;
    }

    let pages = [];
    try {
      const data = await res.json();
      if (!Array.isArray(data.query?.pages)) throw new Error('Missing Wikipedia pages');
      pages = data.query.pages;
    } catch {
      release();
      for (const cbs of callbacksMap.values()) {
        for (const cb of cbs) cb(null);
      }
      return;
    }
    release();

    const foundTitles = new Set();
    for (const page of pages) {
      const pageTitle = page.title;
      foundTitles.add(pageTitle);
      let coords = null;
      let locationName = null;
      let englishTitle = null;
      let country = null;

      if (page.coordinates && page.coordinates[0]) {
        const c = page.coordinates[0];
        coords = [c.lon, c.lat];
        locationName = resolveLocationFromCoord(c);
        let countryCode = c.country ? c.country.toUpperCase() : null;
        if (!countryCode && c.region && c.region.includes('-')) {
          countryCode = c.region.split('-')[0].toUpperCase();
        }
        country = countryCode ? (ISO_COUNTRIES[countryCode] || countryCode) : getCountryFromCoords(c.lon, c.lat);
      }

      if (sUrl.includes('en.wikipedia.org')) {
        englishTitle = pageTitle;
      } else if (page.langlinks && page.langlinks[0] && page.langlinks[0].title) {
        englishTitle = page.langlinks[0].title;
      }

      const result = (coords || englishTitle) ? { coords, locationName, englishTitle, country } : null;

      setBoundedMap(STATE.articleCache, `${sUrl}/${pageTitle.toLowerCase()}`, result, 3000);
      const cbs = callbacksMap.get(pageTitle) || [];
      for (const cb of cbs) cb(result);
    }

    for (const [t, cbs] of callbacksMap.entries()) {
      if (!foundTitles.has(t)) {
        setBoundedMap(STATE.articleCache, `${sUrl}/${t.toLowerCase()}`, null, 3000);
        for (const cb of cbs) cb(null);
      }
    }
  }
}

const coordBatcher = new CoordinateBatcher();

// A hidden tab stops doing outbound work, but not the instant it is hidden.
// Suspending immediately meant a glance at another tab killed every lookup,
// which starved the map of arcs, which let the render loop fall asleep with
// nothing on screen. Coming back then showed a dead map until a fresh lookup
// completed. Waiting first means a quick switch away keeps playing, while a
// tab left in the background all afternoon still goes quiet, which was the
// point of the guard.
const IDLE_SUSPEND_MS = 60000;
let idleSuspendTimer = null;

function isMapSuspended() {
  return document.hidden && STATE.hiddenSince !== 0
    && (Date.now() - STATE.hiddenSince) >= IDLE_SUSPEND_MS;
}

document.addEventListener('visibilitychange', () => {
  if (document.hidden) {
    STATE.hiddenSince = Date.now();
    if (idleSuspendTimer === null) {
      idleSuspendTimer = setTimeout(() => {
        idleSuspendTimer = null;
        if (!document.hidden) return;
        coordBatcher.clearPending();
        STATE.ipQueue.clear();
      }, IDLE_SUSPEND_MS);
    }
    return;
  }

  STATE.hiddenSince = 0;
  if (idleSuspendTimer !== null) {
    clearTimeout(idleSuspendTimer);
    idleSuspendTimer = null;
  }
  // The loop parks itself when nothing is on screen, so after a long absence
  // it has to be started again rather than waiting on the next lookup.
  wakeRenderLoop();
});

// ==========================================
// 7. THROTTLED & INTERACTIVE ACTIVITY FEED
// ==========================================
// A card and its arc are created in the same callback, but the feed used to
// render one card per tick regardless of how fast events arrived. Any time
// arrivals outran that, the queue grew until it hit its cap and every card
// showed up seconds after its arc had already landed. So the queue is bounded
// by age rather than by count: nothing is shown once its arc is gone, and a
// backlog is dropped rather than replayed late.
const FEED_TICK_MS = 280;
const FEED_MAX_AGE_MS = 2500;  // just past the 2200ms arc flight
const FEED_BURST = 3;          // cards per tick while catching up

class ThrottledFeed {
  constructor() {
    this.queue = [];
    this.container = null;
    this.missedWhilePaused = 0;
    this.timer = setInterval(() => this.flush(), FEED_TICK_MS);
  }

  isPaused() {
    return STATE.feedHoverPaused || STATE.feedManualPaused;
  }

  enqueue(item) {
    if (STATE.hideBots && item.event.bot === true) return;
    // Language filter: if active, discard any edit not matching selected language
    if (STATE.selectedLanguage && STATE.selectedLanguage !== 'all') {
      const eventLang = (item.event.wiki || 'en').replace('wiki', '').toLowerCase();
      if (eventLang !== STATE.selectedLanguage) {
        return;
      }
    }

    // Defense-in-depth: if georesolved filter is active, immediately ignore non-geotagged edits
    if (STATE.geoFilterOnly && !item.targetCoords) {
      return;
    }

    // Stamped on arrival: this is what keeps the feed aligned with the map.
    item.enqueuedAt = Date.now();

    if (this.isPaused()) {
      // Count every miss, not just what fits in the buffer, so the banner is
      // honest about how far behind the view has fallen.
      this.missedWhilePaused++;
      this.updatePauseBanner();
    }

    this.queue.push(item);
    if (this.queue.length > 60) this.queue.shift();
  }

  updatePauseBanner() {
    const banner = document.getElementById('feed-pause-banner');
    const countSpan = document.getElementById('feed-buffered-count');
    if (banner && countSpan) {
      banner.style.display = 'flex';
      countSpan.textContent = this.missedWhilePaused;
    }
  }

  hidePauseBanner() {
    const banner = document.getElementById('feed-pause-banner');
    if (banner) banner.style.display = 'none';
    this.missedWhilePaused = 0;
  }

  flush() {
    // Paused: hold the view still. The backlog is not replayed on resume —
    // it ages out below, so resuming jumps to live instead of rewinding.
    if (this.isPaused()) return;

    // Drop anything whose arc has already finished flying.
    const cutoff = Date.now() - FEED_MAX_AGE_MS;
    while (this.queue.length > 0 && this.queue[0].enqueuedAt < cutoff) {
      this.queue.shift();
    }

    // Purge head-of-line items the active filters no longer accept. Both can
    // change after an item was queued, so this is not redundant with enqueue.
    if (STATE.selectedLanguage && STATE.selectedLanguage !== 'all') {
      while (this.queue.length > 0) {
        const topLang = (this.queue[0].event.wiki || 'en').replace('wiki', '').toLowerCase();
        if (topLang !== STATE.selectedLanguage) {
          this.queue.shift();
        } else {
          break;
        }
      }
    }

    if (STATE.geoFilterOnly) {
      while (this.queue.length > 0 && !this.queue[0].targetCoords) {
        this.queue.shift();
      }
    }

    this.hidePauseBanner();
    if (this.queue.length === 0) return;

    if (!this.container) {
      this.container = document.getElementById('feed-container');
      if (!this.container) return;
    }

    if (STATE.hideBots) this.queue = this.queue.filter(item => item.event.bot !== true);

    // Take the newest arrivals and drop whatever we could not keep up with.
    // Rendering them in arrival order keeps the column chronological, while
    // discarding the remainder is what stops lag from accumulating.
    const batch = this.queue.splice(Math.max(0, this.queue.length - FEED_BURST));
    this.queue.length = 0;

    for (const item of batch) {
      this.renderCard(item);
    }

    this.trim();
  }

  renderCard(item) {
    if (STATE.hideBots && item.event.bot === true) return;
    const { event, diff, isAnonymous, targetCoords, locationName, englishTitle } = item;

    const card = document.createElement('div');
    card.className = `feed-card ${targetCoords ? 'geotagged' : ''}`;
    card.tabIndex = 0;
    card.setAttribute('role', 'button');
    card.addEventListener('keydown', e => {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        e.stopPropagation();
        card.click();
      }
    });
    card._item = item;

    const lang = (event.wiki || 'en').replace('wiki', '').toUpperCase();
    const isAdd = diff >= 0;
    const diffSign = isAdd ? '+' : '';
    const diffClass = isAdd ? 'add' : 'del';

    const editorLabel = isAnonymous ? `IP ${event.user}` : event.user;
    const fromCountry = item.originCountry && item.originCountry !== 'Earth' ? item.originCountry : (item.originCoords ? getCountryFromCoords(item.originCoords[0], item.originCoords[1]) : null);
    const toCountry = item.targetCountry && item.targetCountry !== 'Earth' ? item.targetCountry : (targetCoords ? extractCountryFromTarget({ coords: targetCoords, locationName }, targetCoords) : null);

    let routeText = '';
    if (toCountry) {
      const fromLabel = fromCountry && fromCountry !== 'Earth' ? fromCountry : 'Unknown';
      routeText = `${fromLabel} ➔ ${toCountry}`;
    }

    const targetRoute = routeText ? escapeHtml(routeText) : '';
    const displayTitle = (STATE.autoTranslate && englishTitle) ? englishTitle : event.title;

    card.innerHTML = `
      <div class="feed-card-header">
        <span class="wiki-tag">${lang}</span>
        <span class="diff-badge ${diffClass}">${diffSign}${diff} B</span>
      </div>
      <div class="feed-card-title" title="${escapeHtml(displayTitle)}">
        ${escapeHtml(displayTitle)}
      </div>
      <div class="feed-card-meta">
        <span>${escapeHtml(editorLabel)}</span>
        <span class="feed-route" title="${targetRoute}">${targetRoute}</span>
      </div>
    `;

    // Asynchronous translation fallback if auto-translate is active and not English
    const wikiLang = getWikiLanguageCode(event.wiki);
    if (STATE.autoTranslate && wikiLang !== 'en') {
      if (!englishTitle || englishTitle.toLowerCase() === event.title.toLowerCase()) {
        translateTextToEnglish(event.title, wikiLang).then(translated => {
          if (translated && translated !== event.title) {
            item.englishTitle = translated;
            const titleElem = card.querySelector('.feed-card-title');
            if (titleElem && STATE.autoTranslate) {
              titleElem.textContent = translated;
              titleElem.title = translated;
            }
            if (STATE.selectedItem === item) {
              const inspectTitle = document.getElementById('inspect-title-link');
              if (inspectTitle && STATE.autoTranslate) {
                inspectTitle.textContent = translated;
              }
            }
          }
        });
      }
    }

    // Click handler to select, center on the right side of the screen, and loop animation
    card.addEventListener('click', () => {
      // Stop previous repeating animation
      stopSelectedItemAnimation();

      // Unselect previous card
      if (STATE.selectedCard) {
        STATE.selectedCard.classList.remove('selected');
      }
      card.classList.add('selected');
      STATE.selectedCard = card;
      STATE.selectedItem = item;

      // Open Inspector with full metadata
      openInspector(item);

      // Center camera focusing on right side of screen
      focusSelectedItem(item);

      // Start continuous repeating animation (1s delay after landing)
      playSelectedItemAnimation(item);
    });

    this.container.prepend(card);
  }

  trim() {
    // Keep feed trimmed, but don't delete currently selected card
    while (this.container.children.length > CONFIG.maxFeedItems) {
      const last = this.container.lastChild;
      if (last === STATE.selectedCard && this.container.children.length > 1) {
        // Drop second-to-last if last is selected
        this.container.removeChild(this.container.children[this.container.children.length - 2]);
      } else {
        this.container.removeChild(last);
      }
    }
  }
}

const feed = new ThrottledFeed();

// Toggle Feed Pause / Resume
function toggleFeedPause(forceState = null) {
  STATE.feedManualPaused = forceState !== null ? forceState : !STATE.feedManualPaused;
  if (mobileUI.enabled && !STATE.feedManualPaused) {
    document.getElementById('feed-container').scrollTop = 0;
    STATE.feedHoverPaused = false;
  }
  const btn = document.getElementById('btn-feed-pause');
  if (btn) {
    btn.setAttribute('aria-pressed', String(STATE.feedManualPaused));
    btn.classList.toggle('active', STATE.feedManualPaused);
    if (STATE.feedManualPaused) {
      btn.innerHTML = `
        <svg width="11" height="11" viewBox="0 0 24 24" fill="currentColor" style="vertical-align:-1px; margin-right:3px;">
          <polygon points="5 3 19 12 5 21 5 3"></polygon>
        </svg>
        Resume
      `;
    } else {
      btn.innerHTML = `
        <svg width="11" height="11" viewBox="0 0 24 24" fill="currentColor" style="vertical-align:-1px; margin-right:3px;">
          <rect x="6" y="4" width="4" height="16"></rect>
          <rect x="14" y="4" width="4" height="16"></rect>
        </svg>
        Pause
      `;
    }
  }

  if (STATE.feedManualPaused) {
    feed.updatePauseBanner();
  } else {
    feed.hidePauseBanner();
  }
}

// ==========================================
// 8. SYNAPSE INSPECTOR PANEL LOGIC
// ==========================================
function openInspector(item) {
  const panel = document.getElementById('inspector-panel');
  if (!panel) return;

  const { event, diff, isAnonymous, originCoords, targetCoords, locationName, englishTitle } = item;

  // Header badges
  const lang = (event.wiki || 'enwiki').replace('wiki', '').toUpperCase();
  document.getElementById('inspect-wiki').textContent = `${lang}WIKI`;
  document.getElementById('inspect-type').textContent = (event.type || 'EDIT').toUpperCase();

  const isAdd = diff >= 0;
  const diffElem = document.getElementById('inspect-diff');
  diffElem.textContent = `${isAdd ? '+' : ''}${diff} B`;
  diffElem.className = `diff-badge ${isAdd ? 'add' : 'del'}`;

  // Article Title & Links
  const articleUrl = event.server_url ? `${event.server_url}/wiki/${encodeURIComponent(event.title)}` : '#';
  const titleLink = document.getElementById('inspect-title-link');
  titleLink.textContent = (STATE.autoTranslate && englishTitle) ? englishTitle : event.title;
  titleLink.href = articleUrl;
  document.getElementById('btn-inspect-wiki-link').href = articleUrl;

  // Revision comparison diff link
  const diffLinkBtn = document.getElementById('btn-inspect-diff-link');
  if (event.revision && event.revision.new && event.revision.old) {
    const diffUrl = `${event.server_url || 'https://en.wikipedia.org'}/w/index.php?diff=${event.revision.new}&oldid=${event.revision.old}`;
    diffLinkBtn.href = diffUrl;
    diffLinkBtn.style.display = 'flex';
  } else {
    diffLinkBtn.style.display = 'none';
  }

  // Contributor details
  const userElem = document.getElementById('inspect-user');
  userElem.textContent = isAnonymous ? `Anonymous IP (${event.user})` : event.user;

  const originElem = document.getElementById('inspect-origin');
  if (originCoords) {
    originElem.textContent = `${originCoords[1].toFixed(2)}°, ${originCoords[0].toFixed(2)}° (Approx)`;
  } else {
    originElem.textContent = 'Decentralized';
  }

  // Target Geotag & Distance row
  const targetRow = document.getElementById('inspect-row-target');
  if (targetCoords) {
    targetRow.style.display = 'grid';
    const locDisplay = locationName
      ? `${locationName} (${targetCoords[1].toFixed(2)}°, ${targetCoords[0].toFixed(2)}°)`
      : `${targetCoords[1].toFixed(4)}°, ${targetCoords[0].toFixed(4)}°`;
    document.getElementById('inspect-target-coords').textContent = locDisplay;

    if (originCoords) {
      const dist = Math.round(haversineDistanceKm(originCoords, targetCoords));
      document.getElementById('inspect-distance').textContent = `${dist.toLocaleString()} km`;
    } else {
      document.getElementById('inspect-distance').textContent = 'Direct Emission';
    }
  } else {
    targetRow.style.display = 'none';
  }

  // Comment / Summary
  const commentElem = document.getElementById('inspect-comment');
  const commentText = event.comment || event.parsedcomment || '';
  if (commentText.trim()) {
    commentElem.textContent = `"${commentText}"`;
    commentElem.style.fontStyle = 'italic';
  } else {
    commentElem.textContent = 'No edit summary provided.';
    commentElem.style.fontStyle = 'normal';
  }

  // Length & Metadata
  const oldLen = event.length ? event.length.old : 0;
  const newLen = event.length ? event.length.new : 0;
  document.getElementById('inspect-length').textContent = `${oldLen} ➔ ${newLen} B`;

  const date = new Date(event.timestamp ? event.timestamp * 1000 : Date.now());
  document.getElementById('inspect-time').textContent = date.toTimeString().split(' ')[0] + ' UTC';

  // Flags
  const flags = [];
  if (event.bot) flags.push('Bot');
  if (event.minor) flags.push('Minor');
  if (event.patrolled) flags.push('Patrolled');
  if (event.type === 'new') flags.push('New Page');
  document.getElementById('inspect-flags').textContent = flags.length > 0 ? flags.join(' • ') : 'Standard Edit';

  // Fly button (re-centers between the 2 points and restarts animation)
  const flyBtn = document.getElementById('btn-inspect-fly');
  flyBtn.onclick = () => {
    stopSelectedItemAnimation();
    focusSelectedItem(item);
    playSelectedItemAnimation(item);
  };

  // Show panel
  mobileUI.openPanel('inspector');
  panel.style.display = 'flex';
}

function closeInspector() {
  stopSelectedItemAnimation();
  const panel = document.getElementById('inspector-panel');
  if (panel) panel.style.display = 'none';
  if (STATE.selectedCard) {
    STATE.selectedCard.classList.remove('selected');
    STATE.selectedCard = null;
  }
  STATE.selectedItem = null;
  mobileUI.closePanel('inspector');
}

// ==========================================
// 9. REAL-TIME EVENT INGESTION & PIPELINE
// ==========================================
// Wikimedia recycles long-lived SSE connections, so drops are routine and
// EventSource retries them by itself. Two cases it does not cover leave the map
// silently frozen: a fatal error, after which it gives up and nothing restarts
// it, and a socket that stops delivering while still reporting OPEN (laptop
// sleep, network change) without ever firing onerror. So the connection is
// owned here and aged out on silence.
const STREAM_RETRY_MIN = 2000;
const STREAM_RETRY_MAX = 60000;
const STREAM_STALE_AFTER = 60000; // the firehose is never quiet this long
const STREAM_WATCHDOG_MS = 15000;

function initEventStream() {
  connectEventStream();

  // Telemetry rotation and the watchdog outlive any single connection, so they
  // are started once here rather than per connect.
  setInterval(() => {
    STATE.bucketIndex = (STATE.bucketIndex + 1) % 12;
    STATE.rateBuckets[STATE.bucketIndex] = 0;
    updateTelemetryRates();
  }, 5000);

  setInterval(checkStreamHealth, STREAM_WATCHDOG_MS);
}

function connectEventStream() {
  closeEventStream();

  // Count the attempt as activity so the watchdog gives the handshake room.
  STATE.lastEventAt = Date.now();

  const es = new EventSource(CONFIG.streamUrl);
  STATE.eventSource = es;

  es.onmessage = (e) => {
    STATE.lastEventAt = Date.now();
    mobileUI.setStreamStatus(true);
    // Only a delivered event proves the connection works — opening does not.
    STATE.streamRetryMs = 0;
    try {
      handleWikiEvent(JSON.parse(e.data));
    } catch {
      // Ignore malformed heartbeats
    }
  };

  es.onerror = () => {
    mobileUI.setStreamStatus(false);
    // Transport blips are retried internally and land here with readyState
    // CONNECTING; leave those alone. CLOSED means it has given up for good.
    if (es.readyState === EventSource.CLOSED) {
      scheduleStreamReconnect();
    }
  };

  // Clear any "reconnecting" readout left over from the attempt that failed.
  updateTelemetryRates();
}

function closeEventStream() {
  const es = STATE.eventSource;
  if (!es) return;
  es.onmessage = null;
  es.onerror = null;
  es.close();
  STATE.eventSource = null;
}

function scheduleStreamReconnect() {
  if (STATE.streamReconnectTimer !== null) return; // one attempt in flight

  closeEventStream();
  STATE.streamRetryMs = STATE.streamRetryMs
    ? Math.min(STATE.streamRetryMs * 2, STREAM_RETRY_MAX)
    : STREAM_RETRY_MIN;

  STATE.streamReconnectTimer = setTimeout(() => {
    STATE.streamReconnectTimer = null;
    connectEventStream();
  }, STATE.streamRetryMs);

  // Repaint only once the flag is set, or the readout renders the state we
  // are leaving rather than the one we are entering.
  updateTelemetryRates();
}

function checkStreamHealth() {
  if (STATE.streamReconnectTimer !== null) return; // already on it
  if (Date.now() - STATE.lastEventAt < STREAM_STALE_AFTER) return;

  // Silence this long means the socket is dead whatever readyState claims.
  scheduleStreamReconnect();
}

function handleWikiEvent(event) {
  if (event.type !== 'edit' && event.type !== 'new') return;
  // Strictly filter to Main article namespace (0) — eliminates talk, user, file, template, and category edits
  if (event.namespace !== 0) return;

  // Language filter: if active, discard edits from all other wikis immediately (stops missiles, sounds, shockwaves, rate)
  if (STATE.selectedLanguage && STATE.selectedLanguage !== 'all') {
    const eventLang = getWikiLanguageCode(event.wiki);
    if (eventLang !== STATE.selectedLanguage) {
      return;
    }
  }

  let diff = 0;
  if (event.length) {
    if (typeof event.length === 'number') {
      diff = event.length;
    } else {
      const newL = typeof event.length.new === 'number' ? event.length.new : 0;
      const oldL = typeof event.length.old === 'number' ? event.length.old : 0;
      diff = newL - oldL;
    }
  }
  if (isNaN(diff)) diff = 0;
  const isAnonymous = isIpAddress(event.user);
  let editorCoords = null;

  if (isAnonymous) {
    editorCoords = getIpCoordinates(event.user, event.wiki);
  } else {
    editorCoords = getLanguageCentroid(event.wiki);
  }

  const originCountry = resolveOriginCountry(event, editorCoords);
  const serverUrl = event.server_url || `https://${(event.wiki || 'enwiki').replace('wiki', '') || 'en'}.wikipedia.org`;

  coordBatcher.resolve(event.title, serverUrl, (resolved) => {
    const targetCoords = resolved ? (Array.isArray(resolved) ? resolved : resolved.coords) : null;
    const locationName = resolved && !Array.isArray(resolved) ? resolved.locationName : null;
    const englishTitle = resolved && !Array.isArray(resolved) ? resolved.englishTitle : null;
    const targetCountry = extractCountryFromTarget(resolved, targetCoords);
    const hasSubjectCoords = Boolean(targetCoords);

    if (STATE.geoFilterOnly && !hasSubjectCoords) return;

    // Keep both session aggregates so the filter can switch instantly without replaying events.
    const edit = { originCountry, targetCountry, diff };
    scoreboard.recordEdit(edit);
    if (event.bot !== true) nonBotScoreboard.recordEdit(edit);
    STATE.scoreboardDirty = true;

    // Read the current filter here: coordinate resolution may finish after a toggle.
    if (STATE.hideBots && event.bot === true) return;
    if (hasSubjectCoords) {
      STATE.geoResolvedCount++;
      const geoStat = document.getElementById('stat-geotags');
      if (geoStat) geoStat.textContent = STATE.geoResolvedCount;
    }
    STATE.rateBuckets[STATE.bucketIndex]++;
    updateTelemetryRates();

    audio.playEditTone(diff);

    if (editorCoords && targetCoords) {
      launchArc(editorCoords, targetCoords, diff, event.title, event.user, false, null, event.bot === true);
    } else if (editorCoords) {
      spawnShockwave(editorCoords, diff, event.title, false, event.bot === true);
    } else if (targetCoords) {
      spawnShockwave(targetCoords, diff, event.title, true, event.bot === true);
    }

    feed.enqueue({ event, diff, isAnonymous, originCoords: editorCoords, targetCoords, locationName, englishTitle, originCountry, targetCountry });
  });
}

function launchArc(origin, target, diff, title, user, isSelectedRepeat = false, itemRef = null, isBot = itemRef?.event?.bot === true) {
  if (STATE.hideBots && isBot) return;
  if (STATE.arcs.length >= CONFIG.maxActiveArcs) {
    // Never evict a user-selected repeating arc
    const dropIdx = STATE.arcs.findIndex(a => !a.isSelectedRepeat);
    if (dropIdx !== -1) {
      STATE.arcs.splice(dropIdx, 1);
    } else {
      STATE.arcs.shift();
    }
  }

  const isAdd = diff >= 0;
  const color = isSelectedRepeat ? '#00f0ff' : (isAdd ? '#10b981' : '#f43f5e');

  const waypoints = precomputeArcWaypoints(origin, target, 32);
  const startWp = waypoints[0];
  const endWp = waypoints[waypoints.length - 1];

  const p1 = STATE.map.project(startWp);
  const p2 = STATE.map.project(endWp);
  const dist = Math.hypot(p2.x - p1.x, p2.y - p1.y);

  // Cache the camera-projected flight path for the overlay renderer.
  const screenWaypoints = new Float64Array(waypoints.length * 2);

  const arc = {
    id: Math.random().toString(36).substring(7),
    origin: startWp,
    target: target,
    targetWp: endWp,
    waypoints: waypoints,
    screenWaypoints: screenWaypoints,
    distancePx: dist,
    worldHeight: Math.min(180, dist * 0.22) / (512 * Math.pow(2, STATE.map.getZoom())),
    diff: diff,
    title: title,
    user: user,
    progress: 0.0,
    startTime: performance.now(),
    duration: 2200,
    color: color,
    isBot,
    isSelectedRepeat: isSelectedRepeat,
    itemRef: itemRef
  };
  projectArcWaypoints(arc);
  STATE.arcs.push(arc);

  wakeRenderLoop();
}

function isIpAddress(user) {
  if (!user || typeof user !== 'string') return false;
  // IPv4: exactly 4 octets 0-255 separated by dots
  const ipv4Parts = user.split('.');
  if (ipv4Parts.length === 4) {
    return ipv4Parts.every(part => /^\d{1,3}$/.test(part) && Number(part) >= 0 && Number(part) <= 255);
  }
  // IPv6: must contain at least 2 colons and valid hex/colon characters (prevents hex usernames like C960657)
  if (user.includes(':') && user.split(':').length >= 3 && /^[0-9a-fA-F:]{3,39}$/.test(user)) {
    return true;
  }
  return false;
}

function getIpCoordinates(ip, wiki) {
  if (STATE.ipCache.has(ip)) {
    return STATE.ipCache.get(ip);
  }

  const fallback = getLanguageCentroid(wiki);
  setBoundedMap(STATE.ipCache, ip, fallback, 2000);

  if (isMapSuspended()) return fallback;

  if (STATE.ipQueue.size < 40) {
    STATE.ipQueue.add(ip);
    processIpQueue();
  }

  return fallback;
}

// Private and link-local ranges never resolve — don't spend a request on them.
function isPrivateIp(ip) {
  if (!ip) return true;
  if (ip.startsWith('10.') || ip.startsWith('127.') || ip.startsWith('192.168.')) return true;
  if (/^172\.(1[6-9]|2\d|3[01])\./.test(ip)) return true;
  if (/^169\.254\./.test(ip)) return true;
  const lower = ip.toLowerCase();
  return lower === '::1' || lower.startsWith('fc') || lower.startsWith('fd') || lower.startsWith('fe80');
}

async function processIpQueue() {
  if (STATE.isProcessingIpQueue || STATE.ipQueue.size === 0) return;
  STATE.isProcessingIpQueue = true;

  while (STATE.ipQueue.size > 0) {
    const ip = STATE.ipQueue.values().next().value;
    STATE.ipQueue.delete(ip);

    if (isPrivateIp(ip)) continue;

    // The governor owns the pacing and the 429 backoff; a null response just
    // means this IP keeps its language-centroid fallback.
    const res = await ipApiGovernor.submit(`https://free.freeipapi.com/api/json/${encodeURIComponent(ip)}`);
    if (!res || !res.ok) continue;

    try {
      const data = await res.json();
      if (data.latitude && data.longitude) {
        setBoundedMap(STATE.ipCache, ip, [data.longitude, data.latitude], 2000);
        const country = data.countryName || (data.countryCode && ISO_COUNTRIES[data.countryCode]) || null;
        if (country) {
          setBoundedMap(STATE.ipCountryCache, ip, country, 2000);
        }
      }
    } catch {
      // Malformed body — keep the fallback.
    }
  }

  STATE.isProcessingIpQueue = false;
}

function getLanguageCentroid(wiki) {
  const options = WIKI_CENTROIDS[wiki] || WIKI_CENTROIDS.enwiki;
  const base = options[Math.floor(Math.random() * options.length)];
  const jitterX = (Math.random() - 0.5) * 3.2;
  const jitterY = (Math.random() - 0.5) * 2.2;
  return [base[0] + jitterX, base[1] + jitterY];
}

function updateTelemetryRates() {
  mobileUI.setStreamStatus(Boolean(STATE.eventSource && STATE.eventSource.readyState === EventSource.OPEN));
  const rateElem = document.getElementById('stat-rate');
  if (!rateElem) return;

  // A dead stream reads as a genuine lull otherwise, which is the whole reason
  // a stalled connection used to go unnoticed.
  if (STATE.streamReconnectTimer !== null) {
    rateElem.innerHTML = '— <small style="font-size:10px; color:var(--text-muted)">reconnecting</small>';
    return;
  }

  let editsPerMin = 0;
  for (let i = 0; i < 12; i++) {
    editsPerMin += STATE.rateBuckets[i];
  }

  rateElem.innerHTML = `${editsPerMin} <small style="font-size:10px; color:var(--text-muted)">edits/m</small>`;
}

function escapeHtml(str) {
  if (!str) return '';
  return str.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

// ==========================================
// 10. GLOBAL EDIT SCOREBOARD / LEADERBOARD
// ==========================================

function resolveOriginCountry(event, editorCoords) {
  // 1. IP country cache from FreeIPApi
  if (isIpAddress(event.user)) {
    const cachedCountry = STATE.ipCountryCache.get(event.user);
    if (cachedCountry) return cachedCountry;
  }

  // 2. Geocoded coordinates (IP or jittered language centroid)
  if (editorCoords && Array.isArray(editorCoords)) {
    const country = getCountryFromCoords(editorCoords[0], editorCoords[1]);
    if (country && country !== 'Earth') return country;
  }

  // 3. Language fallback primary nation
  const langCode = getWikiLanguageCode(event.wiki);
  const langOption = LANGUAGE_OPTIONS.find(l => l.code === langCode);
  if (langOption && langOption.countries && langOption.countries.length > 0) {
    const primary = langOption.countries[0];
    if (ISO_COUNTRIES[primary]) return ISO_COUNTRIES[primary];
    if (primary !== 'All' && primary !== 'Global' && primary !== 'World') return primary;
  }

  return 'Earth';
}

function extractCountryFromTarget(resolved, targetCoords) {
  if (!resolved && !targetCoords) return null;

  if (resolved && typeof resolved === 'object') {
    if (resolved.country) return resolved.country;
    if (resolved.locationName) {
      const parts = resolved.locationName.split(',');
      const candidate = parts[parts.length - 1].trim();
      if (COUNTRY_NAME_TO_CODE[candidate.toLowerCase()]) {
        return ISO_COUNTRIES[COUNTRY_NAME_TO_CODE[candidate.toLowerCase()]] || candidate;
      }
    }
  }

  const coords = Array.isArray(resolved) ? resolved : (resolved && resolved.coords ? resolved.coords : targetCoords);
  if (coords && Array.isArray(coords)) {
    const country = getCountryFromCoords(coords[0], coords[1]);
    if (country && country !== 'Earth') return country;
  }

  return null;
}

class ScoreboardManager {
  constructor() {
    this.countries = new Map();
    this.totalEdits = 0;
    this.totalForeignEdits = 0;
    this.totalFluxBytes = 0;
  }

  reset() {
    this.countries.clear();
    this.totalEdits = 0;
    this.totalForeignEdits = 0;
    this.totalFluxBytes = 0;
  }

  _getOrCreate(countryName) {
    if (!this.countries.has(countryName)) {
      this.countries.set(countryName, {
        name: countryName,
        flag: getCountryFlag(countryName),
        totalEdits: 0,
        additions: 0,
        deletions: 0,
        bytesAdded: 0,
        bytesDeleted: 0,
        domestic: {
          total: 0,
          additions: 0,
          deletions: 0
        },
        targets: new Map()
      });
    }
    return this.countries.get(countryName);
  }

  calculateScore(additions, deletions) {
    // Default Activity Points: additions = 2 pts, deletions = 1 pt
    return (additions * 2) + (deletions * 1);
  }

  recordEdit({ originCountry, targetCountry, diff }) {
    if (!originCountry || originCountry === 'Earth') return;

    this.totalEdits++;
    this.totalFluxBytes += Math.abs(diff);

    const isAdd = diff >= 0;
    const origin = this._getOrCreate(originCountry);

    origin.totalEdits++;
    if (isAdd) {
      origin.additions++;
      origin.bytesAdded += Math.abs(diff);
    } else {
      origin.deletions++;
      origin.bytesDeleted += Math.abs(diff);
    }

    if (!targetCountry || targetCountry === 'Earth') return;

    const isDomestic = originCountry.toLowerCase() === targetCountry.toLowerCase();
    if (isDomestic) {
      origin.domestic.total++;
      if (isAdd) {
        origin.domestic.additions++;
      } else {
        origin.domestic.deletions++;
      }
      return;
    }

    this.totalForeignEdits++;
    this._getOrCreate(targetCountry);

    if (!origin.targets.has(targetCountry)) {
      origin.targets.set(targetCountry, {
        name: targetCountry,
        flag: getCountryFlag(targetCountry),
        total: 0,
        additions: 0,
        deletions: 0
      });
    }

    const tStats = origin.targets.get(targetCountry);
    tStats.total++;
    if (isAdd) {
      tStats.additions++;
    } else {
      tStats.deletions++;
    }
  }

  getTopOriginCountries(limit = 10) {
    const list = Array.from(this.countries.values())
      .filter(c => c.totalEdits > 0)
      .map(c => {
        const score = this.calculateScore(c.additions, c.deletions);
        return { ...c, score };
      });

    list.sort((a, b) => b.score - a.score || b.totalEdits - a.totalEdits);
    return list.slice(0, limit);
  }

  getIncomingCountries(targetCountry, limit = 3) {
    const incoming = [];
    for (const origin of this.countries.values()) {
      if (origin.name.toLowerCase() === targetCountry.toLowerCase()) continue;
      const stats = origin.targets.get(targetCountry);
      if (stats) incoming.push({ ...stats, name: origin.name, flag: origin.flag,
        score: this.calculateScore(stats.additions, stats.deletions) });
    }
    incoming.sort((a, b) => b.total - a.total || b.score - a.score);
    return incoming.slice(0, limit);
  }
}

const scoreboard = new ScoreboardManager();
const nonBotScoreboard = new ScoreboardManager();

function setBotFilter(enabled) {
  STATE.hideBots = Boolean(enabled);
  const button = document.getElementById('btn-hide-bots');
  button.classList.toggle('active', STATE.hideBots);
  button.setAttribute('aria-pressed', String(STATE.hideBots));
  document.getElementById('bot-filter-status').textContent = STATE.hideBots
    ? 'Bots hidden from map, feed & scores' : 'All edits · includes bots';
  if (STATE.hideBots) {
    if (STATE.selectedItem?.event.bot === true) closeInspector();
    feed.queue = feed.queue.filter(item => item.event.bot !== true);
    document.querySelectorAll('.feed-card').forEach(card => {
      if (card._item?.event.bot === true) card.remove();
    });
    STATE.arcs = STATE.arcs.filter(arc => !arc.isBot);
    STATE.shockwaves = STATE.shockwaves.filter(wave => !wave.isBot);
    STATE.particles = STATE.particles.filter(particle => !particle.isBot);
    wakeRenderLoop();
  }
  STATE.rateBuckets.fill(0);
  updateTelemetryRates();
  STATE.scoreboardDirty = true;
  renderScoreboard();
}


function toggleScoreboard(forceOpen = null) {
  const panel = document.getElementById('scoreboard-panel');
  const btn = document.getElementById('btn-toggle-scoreboard');
  if (!panel) return;

  const nextState = forceOpen !== null ? forceOpen : !STATE.scoreboardOpen;
  if (nextState) mobileUI.openPanel('scoreboard');
  STATE.scoreboardOpen = nextState;

  panel.style.display = STATE.scoreboardOpen ? 'flex' : 'none';
  if (btn) btn.classList.toggle('active', STATE.scoreboardOpen);

  if (STATE.scoreboardOpen) {
    renderScoreboard();
  } else {
    mobileUI.closePanel('scoreboard');
  }
}

// Keyed rows keep their identity, transitions, and scroll position during live updates.
const raceRows = new Map();
let raceLeader = null;
const raceColors = ['#63d7cf', '#a99bff', '#f49fbc', '#86c7ff', '#b7da80', '#f3b77c'];
function countryRaceColor(name) {
  let hash = 0;
  for (const char of name) hash = (Math.imul(hash, 31) + char.codePointAt(0)) | 0;
  return raceColors[(hash >>> 0) % raceColors.length];
}

function renderScoreboard() {
  if (!STATE.scoreboardOpen) return;
  const body = document.getElementById('scoreboard-body');
  const list = document.getElementById('country-race-list');
  if (!body || !list) return;
  const scrollTop = body.scrollTop;
  const board = STATE.hideBots ? nonBotScoreboard : scoreboard;
  const countries = Array.from(board.countries.values()).filter(c => c.totalEdits > 0).length;
  const format = value => value.toLocaleString('en-US');
  document.getElementById('scoreboard-summary').textContent =
    format(countries) + (countries === 1 ? ' country · ' : ' countries · ') +
    format(board.totalEdits) + (board.totalEdits === 1 ? ' edit' : ' edits');

  const origins = board.getTopOriginCountries(3);
  document.getElementById('scoreboard-empty').hidden = origins.length > 0;
  list.hidden = origins.length === 0;
  const activeNames = new Set(origins.map(origin => origin.name));
  for (const [name, row] of raceRows) {
    if (!activeNames.has(name)) { row.remove(); raceRows.delete(name); }
  }
  const leader = origins[0]?.name ?? null;
  const leaderChanged = raceLeader !== null && leader !== null && raceLeader !== leader;
  origins.forEach((origin, index) => {
    let row = raceRows.get(origin.name);
    if (!row) {
      row = document.createElement('li');
      row.className = 'race-row';
      row.style.setProperty('--race-color', countryRaceColor(origin.name));
      row.innerHTML = '<span class="race-rank"></span><span class="race-flag" aria-hidden="true"></span>' +
        '<span class="race-name"></span><span class="race-crown" aria-label="Leader">👑</span>' +
        '<span class="race-score"></span><span class="race-track" aria-hidden="true"><span class="race-bar"></span></span>' +
        '<p class="race-edit-details"></p><div class="race-incoming"><div class="race-incoming-heading">Most incoming edits <span>from other countries</span></div>' +
        '<ol class="race-incoming-list"></ol><p class="race-no-incoming">No incoming edits from other countries yet.</p></div>';
      row.querySelector('.race-flag').textContent = origin.flag;
      row.querySelector('.race-name').textContent = origin.name;
      raceRows.set(origin.name, row);
      row.querySelector('.race-crown').addEventListener('animationend', event => event.currentTarget.classList.remove('celebrate'));
    }
    row.classList.toggle('is-leader', index === 0);
    row.querySelector('.race-rank').textContent = index + 1;
    row.querySelector('.race-score').textContent = format(origin.score) + ' pts';
    row.querySelector('.race-edit-details').textContent = format(origin.totalEdits) + ' edits · ' + format(origin.additions) + ' adds · ' + format(origin.deletions) + ' removals';
    const incoming = board.getIncomingCountries(origin.name, 3);
    const incomingList = row.querySelector('.race-incoming-list');
    // Small keyed sublists preserve their DOM when only counts change.
    const incomingNames = new Set(incoming.map(source => source.name));
    for (const child of [...incomingList.children]) {
      if (!incomingNames.has(child.dataset.country)) child.remove();
    }
    incoming.forEach((source, position) => {
      let item = [...incomingList.children].find(child => child.dataset.country === source.name);
      if (!item) {
        item = document.createElement('li'); item.dataset.country = source.name;
        item.innerHTML = '<span class="incoming-flag" aria-hidden="true"></span><span class="incoming-name"></span><span class="incoming-count"></span>';
      }
      item.querySelector('.incoming-flag').textContent = source.flag;
      item.querySelector('.incoming-name').textContent = source.name;
      item.querySelector('.incoming-count').textContent = format(source.total) + (source.total === 1 ? ' edit' : ' edits');
      item.title = source.name + ' → ' + origin.name;
      if (incomingList.children[position] !== item) incomingList.insertBefore(item, incomingList.children[position] || null);
    });
    incomingList.hidden = incoming.length === 0;
    row.querySelector('.race-no-incoming').hidden = incoming.length > 0;
    const crown = row.querySelector('.race-crown');
    crown.hidden = index !== 0;
    if (index !== 0) crown.classList.remove('celebrate');
    if (index === 0 && leaderChanged) crown.classList.add('celebrate');
    row.querySelector('.race-bar').style.width = (origin.score / Math.max(1, origins[0].score) * 100) + '%';
    if (list.children[index] !== row) list.insertBefore(row, list.children[index] || null);
  });
  raceLeader = leader;
  body.scrollTop = scrollTop;
}

// ==========================================
// 11. ZEN MODE & FULLSCREEN SEPARATE CONTROLS
// ==========================================
let zenTimeout = null;

// Pure Zen Mode: Hide interface completely
function toggleZenMode() {
  mobileUI.setMenu(false);
  STATE.zenMode = !STATE.zenMode;
  document.body.classList.toggle('zen-active', STATE.zenMode);

  // In Zen mode, inform the user that clicking the disclaimer exits Zen mode
  const attribEl = document.querySelector('.maplibregl-ctrl-attrib');
  if (attribEl) {
    if (STATE.zenMode) {
      attribEl.dataset.origTitle = attribEl.getAttribute('title') || '';
      attribEl.setAttribute('title', 'Click to exit Zen Mode (Hotkey: Z / ESC)');
    } else {
      if (attribEl.dataset.origTitle) {
        attribEl.setAttribute('title', attribEl.dataset.origTitle);
      } else {
        attribEl.removeAttribute('title');
      }
    }
  }

  if (STATE.zenMode) {
    const controlsCluster = document.getElementById('controls-cluster');
    const btnToggleLayers = document.getElementById('btn-toggle-layers');
    if (controlsCluster) {
      controlsCluster.classList.remove('expanded');
      if (btnToggleLayers) {
        btnToggleLayers.setAttribute('aria-expanded', 'false');
        btnToggleLayers.classList.remove('active');
      }
    }
    showZenHint();
  } else {
    clearTimeout(zenTimeout);
    document.body.classList.remove('show-cursor', 'show-hint');
  }
}

// Clicking the attribution / OpenFreeMap disclaimer while in Zen Mode exits Zen Mode
document.addEventListener('click', (e) => {
  const attrib = e.target.closest('.maplibregl-ctrl-attrib');
  if (attrib && STATE.zenMode) {
    e.preventDefault();
    e.stopPropagation();
    toggleZenMode();
  }
}, true);

function showZenHint() {
  document.body.classList.add('show-hint');
  clearTimeout(zenTimeout);
  zenTimeout = setTimeout(() => {
    document.body.classList.remove('show-hint');
  }, 3500);
}

// Pure Fullscreen: Only toggles browser fullscreen
function toggleFullscreen() {
  if (!document.fullscreenElement) {
    document.documentElement.requestFullscreen?.().catch(() => {});
  } else {
    document.exitFullscreen().catch(() => {});
  }
}

document.addEventListener('fullscreenchange', () => {
  const btn = document.getElementById('btn-fullscreen');
  if (btn) {
    btn.classList.toggle('active', Boolean(document.fullscreenElement));
  }
});

let cursorTimeout = null;
window.addEventListener('mousemove', () => {
  if (!STATE.zenMode) return;
  document.body.classList.add('show-cursor');
  clearTimeout(cursorTimeout);
  cursorTimeout = setTimeout(() => {
    document.body.classList.remove('show-cursor');
  }, 2500);
});

// Georesolved queries only filter toggle
function setGeoFilter(enabled) {
  STATE.geoFilterOnly = enabled;

  // Sync Header Button
  const btnHeader = document.getElementById('btn-toggle-georesolved');
  if (btnHeader) {
    btnHeader.setAttribute('aria-label', STATE.geoFilterOnly ? 'Georesolved Only' : 'All Edits');
    btnHeader.classList.toggle('active', STATE.geoFilterOnly);
    btnHeader.innerHTML = STATE.geoFilterOnly
      ? `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2a8 8 0 0 0-8 8c0 5.25 8 12 8 12s8-6.75 8-12a8 8 0 0 0-8-8z"></path><circle cx="12" cy="10" r="3"></circle></svg> <span>Georesolved Only</span>`
      : `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"></circle><line x1="2" y1="12" x2="22" y2="12"></line><path d="M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1-4-10 15.3 15.3 0 0 1 4-10z"></path></svg> <span>All Edits</span>`;
  }

  // Sync Drawer Pill Button
  const btnDrawer = document.getElementById('btn-filter-geo');
  if (btnDrawer) {
    btnDrawer.classList.toggle('active', STATE.geoFilterOnly);
    btnDrawer.textContent = STATE.geoFilterOnly ? 'Georesolved Only' : 'All Edits';
  }

  // Reset rate buckets on filter toggle so telemetry rate transitions cleanly
  STATE.rateBuckets.fill(0);
  updateTelemetryRates();

  // If turning on georesolved-only, clear non-georesolved items immediately
  if (STATE.geoFilterOnly) {
    // 1. Instantly purge all non-geotagged buffered items from memory queue
    feed.queue = feed.queue.filter(item => Boolean(item.targetCoords));

    // 2. Instantly drop non-arrival shockwaves and particles
    STATE.shockwaves = STATE.shockwaves.filter(sw => sw.isArrival);
    STATE.particles.length = 0;

    // 3. Purge non-geotagged DOM cards from feed container
    const feedContainer = document.getElementById('feed-container');
    if (feedContainer) {
      const nonGeoCards = feedContainer.querySelectorAll('.feed-card:not(.geotagged)');
      nonGeoCards.forEach(c => {
        if (c !== STATE.selectedCard) {
          c.remove();
        }
      });
    }

    // 4. Synchronize pause banner if feed is currently paused
    if (feed.queue.length === 0) {
      feed.hidePauseBanner();
    } else if (STATE.feedHoverPaused || STATE.feedManualPaused) {
      feed.updatePauseBanner();
    }
  }
}

// Keyboard shortcuts:
// - Z: Zen Mode (hide interface)
// - F: Fullscreen (browser full screen)
// - G: Toggle Georesolved Queries Only
// - M: Toggle Ambient Audio Synth
// - Space: Pause / Resume live feed
// - Esc: Exit Zen Mode or close Inspector
window.addEventListener('keydown', (e) => {
  if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA') return;
  if (e.key === 'Escape' && mobileUI.menuOpen) {
    mobileUI.setMenu(false, true);
    return;
  }

  if (e.key === 'z' || e.key === 'Z') {
    e.preventDefault();
    toggleZenMode();
  } else if (e.key === 'c' || e.key === 'C') {
    e.preventDefault();
    const btnReset = document.getElementById('btn-reset-view');
    if (btnReset) btnReset.click();
  } else if (e.key === 'f' || e.key === 'F') {
    e.preventDefault();
    toggleFullscreen();
  } else if (e.key === 'g' || e.key === 'G') {
    e.preventDefault();
    setGeoFilter(!STATE.geoFilterOnly);
  } else if (e.key === 'm' || e.key === 'M') {
    e.preventDefault();
    setAudioEnabled(!STATE.audioEnabled, !STATE.audioEnabled);
  } else if (e.key === 'l' || e.key === 'L') {
    e.preventDefault();
    toggleScoreboard();
  } else if (e.code === 'Space') {
    if (e.target.closest('button, a, summary, [role="button"]')) return;
    e.preventDefault();
    toggleFeedPause();
  } else if (e.key === 'Escape') {
    const controlsCluster = document.getElementById('controls-cluster');
    const btnToggleLayers = document.getElementById('btn-toggle-layers');
    if (controlsCluster && controlsCluster.classList.contains('expanded')) {
      controlsCluster.classList.remove('expanded');
      if (btnToggleLayers) {
        btnToggleLayers.setAttribute('aria-expanded', 'false');
        btnToggleLayers.classList.remove('active');
      }
    } else if (STATE.scoreboardOpen) {
      toggleScoreboard(false);
    } else if (document.getElementById('inspector-panel').style.display !== 'none') {
      closeInspector();
    } else if (STATE.zenMode) {
      toggleZenMode();
    }
  }
});

// ==========================================
// 11. FEED AUTO-TRANSLATE & LANGUAGE FILTER
// ==========================================
async function translateTextToEnglish(text, lang) {
  if (!text || typeof text !== 'string') return text;
  const clean = text.replace(/_/g, ' ').trim();
  if (!clean) return clean;
  if (lang === 'en') return clean;

  const cacheKey = `${lang}:${clean}`;
  if (STATE.translationCache.has(cacheKey)) {
    return STATE.translationCache.get(cacheKey);
  }

  // No card is on screen to update.
  if (isMapSuspended()) return clean;

  const remember = (value) => {
    setBoundedMap(STATE.translationCache, cacheKey, value, TRANSLATION_CACHE_MAX);
    return value;
  };

  // Cleared if any provider was throttled or shed rather than answering, so a
  // rate-limited burst does not get mistaken for "there is no translation".
  let everyProviderAnswered = true;

  // 1. Wikidata English label. For an article title this is the correct
  // source rather than a translation: it is the name the English Wikipedia
  // actually uses, not a machine rendering of the foreign one.
  const site = (lang || 'en') + 'wiki';
  const wdUrl = `https://www.wikidata.org/w/api.php?action=wbgetentities&sites=${site}&titles=${encodeURIComponent(clean)}&props=labels&languages=en&format=json&origin=*`;
  const wdRes = await translateGovernor.submit(wdUrl);
  if (!wdRes) {
    everyProviderAnswered = false;
  } else if (wdRes.ok) {
    try {
      const data = await wdRes.json();
      if (data && data.entities) {
        const entity = Object.values(data.entities)[0];
        if (entity && entity.labels && entity.labels.en && entity.labels.en.value) {
          const val = entity.labels.en.value.trim();
          if (val) return remember(val);
        }
      }
    } catch (_) {}
  }

  // 2. MyMemory, for titles with no Wikidata item.
  const src = (lang && lang.length <= 3) ? lang : 'autodetect';
  const mmUrl = `https://api.mymemory.translated.net/get?q=${encodeURIComponent(clean)}&langpair=${src}|en`;
  const mmRes = await translateGovernor.submit(mmUrl);
  if (!mmRes) {
    everyProviderAnswered = false;
  } else if (mmRes.ok) {
    try {
      const data = await mmRes.json();
      if (data && data.responseData && data.responseData.translatedText) {
        const t = data.responseData.translatedText.trim();
        if (t && !t.includes('QUERY LENGTH') && !t.includes('INVALID SOURCE') && t.toLowerCase() !== clean.toLowerCase()) {
          return remember(t);
        }
      }
    } catch (_) {}
  }

  // Remember the untranslated fallback only when every provider actually
  // replied. Caching it after a throttle would pin the title to its original
  // language permanently on the strength of one rate-limited moment.
  if (everyProviderAnswered) remember(clean);
  return clean;
}

function toggleAutoTranslate() {
  STATE.autoTranslate = !STATE.autoTranslate;
  const btn = document.getElementById('btn-feed-translate');
  if (btn) {
    btn.classList.toggle('active', STATE.autoTranslate);
    btn.title = `Auto-Translate Feed to English: ${STATE.autoTranslate ? 'ON' : 'OFF'}`;
  }

  // Update existing cards in feed
  const cards = document.querySelectorAll('#feed-container .feed-card');
  for (const c of cards) {
    const it = c._item;
    if (!it) continue;
    const titleElem = c.querySelector('.feed-card-title');
    if (!titleElem) continue;

    const langCode = getWikiLanguageCode(it.event.wiki);
    const isEnglish = langCode === 'en';

    if (!STATE.autoTranslate) {
      // Revert to original native title
      titleElem.textContent = it.event.title;
      titleElem.title = it.event.title;
    } else {
      if (isEnglish) {
        titleElem.textContent = it.event.title;
        titleElem.title = it.event.title;
      } else if (it.englishTitle && it.englishTitle.toLowerCase() !== it.event.title.toLowerCase()) {
        titleElem.textContent = it.englishTitle;
        titleElem.title = it.englishTitle;
      } else {
        // Translate asynchronously and update title
        translateTextToEnglish(it.event.title, langCode).then(translated => {
          if (translated && translated !== it.event.title) {
            it.englishTitle = translated;
            if (STATE.autoTranslate) {
              titleElem.textContent = translated;
              titleElem.title = translated;
            }
          }
        });
      }
    }
  }

  // Update inspector if open
  if (STATE.selectedItem) {
    const titleLink = document.getElementById('inspect-title-link');
    if (titleLink) {
      const it = STATE.selectedItem;
      const langCode = getWikiLanguageCode(it.event.wiki);
      if (!STATE.autoTranslate) {
        titleLink.textContent = it.event.title;
      } else if (it.englishTitle && it.englishTitle.toLowerCase() !== it.event.title.toLowerCase()) {
        titleLink.textContent = it.englishTitle;
      } else if (langCode !== 'en') {
        translateTextToEnglish(it.event.title, langCode).then(translated => {
          if (translated && STATE.autoTranslate && STATE.selectedItem === it) {
            titleLink.textContent = translated;
          }
        });
      }
    }
  }
}

function setLanguageFilter(langCode) {
  STATE.selectedLanguage = langCode;
  const langOpt = LANGUAGE_OPTIONS.find(l => l.code === langCode) || LANGUAGE_OPTIONS[0];

  const flagElem = document.getElementById('current-lang-flag');
  const labelElem = document.getElementById('current-lang-label');
  const clearBtn = document.getElementById('btn-clear-lang');
  const selBtn = document.getElementById('btn-lang-selector');

  if (flagElem) flagElem.textContent = langOpt.flag;
  if (labelElem) labelElem.textContent = langOpt.code === 'all' ? 'All Languages' : `${langOpt.code.toUpperCase()} · ${langOpt.name}`;
  if (clearBtn) clearBtn.style.display = langOpt.code === 'all' ? 'none' : 'flex';
  if (selBtn) selBtn.classList.toggle('active', langOpt.code !== 'all');

  // Close dropdown
  const dropdown = document.getElementById('lang-dropdown-panel');
  if (dropdown) dropdown.style.display = 'none';
  if (selBtn) selBtn.classList.remove('open');

  // Clear all in-flight missiles (arcs), shockwaves, and particle bursts immediately
  STATE.arcs = [];
  STATE.shockwaves = [];
  STATE.particles = [];

  // Reset rate counter so it immediately measures the chosen language rate
  STATE.rateBuckets.fill(0);
  updateTelemetryRates();

  // If selected item is from another language, stop repeating animation and close inspector
  if (STATE.selectedItem) {
    const itemLang = getWikiLanguageCode(STATE.selectedItem.event.wiki);
    if (langCode !== 'all' && itemLang !== langCode) {
      stopSelectedItemAnimation();
      closeInspector();
    }
  }

  // Prune existing cards in feed that do not match the filter
  const container = document.getElementById('feed-container');
  if (container && langCode !== 'all') {
    const cards = Array.from(container.querySelectorAll('.feed-card'));
    for (const c of cards) {
      const it = c._item;
      if (it) {
        const cardLang = getWikiLanguageCode(it.event.wiki);
        if (cardLang !== langCode) {
          container.removeChild(c);
        }
      }
    }
  }

  // Also purge pending queue items in feed
  if (langCode !== 'all') {
    feed.queue = feed.queue.filter(it => {
      const itemLang = getWikiLanguageCode(it.event.wiki);
      return itemLang === langCode;
    });
  }
}

function initLanguageSelector() {
  const selBtn = document.getElementById('btn-lang-selector');
  const dropdown = document.getElementById('lang-dropdown-panel');
  const searchInput = document.getElementById('lang-search-input');
  const listContainer = document.getElementById('lang-options-list');
  const clearBtn = document.getElementById('btn-clear-lang');

  if (!selBtn || !dropdown || !listContainer) return;

  function renderOptions(filterText = '') {
    listContainer.innerHTML = '';
    const term = filterText.toLowerCase().trim();

    const matches = LANGUAGE_OPTIONS.filter(opt => {
      if (!term) return true;
      if (opt.code.toLowerCase().includes(term)) return true;
      if (opt.name.toLowerCase().includes(term)) return true;
      if (opt.countries.some(c => c.toLowerCase().includes(term))) return true;
      return false;
    });

    if (matches.length === 0) {
      const empty = document.createElement('div');
      empty.className = 'lang-option-item';
      empty.style.color = 'var(--text-dim)';
      empty.textContent = 'No matching languages';
      listContainer.appendChild(empty);
      return;
    }

    for (const opt of matches) {
      const item = document.createElement('div');
      item.className = `lang-option-item ${STATE.selectedLanguage === opt.code ? 'selected' : ''}`;
      item.tabIndex = 0;
      item.setAttribute('role', 'button');
      item.addEventListener('keydown', e => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          e.stopPropagation();
          item.click();
          selBtn.focus();
        }
      });

      const countryHints = opt.code === 'all'
        ? ''
        : opt.countries.slice(0, 3).join(', ');

      item.innerHTML = `
        <span class="lang-opt-flag">${opt.flag}</span>
        <span class="lang-opt-code">${opt.code === 'all' ? 'ALL' : opt.code}</span>
        <span class="lang-opt-name">${escapeHtml(opt.name)}</span>
        <span class="lang-opt-country">${escapeHtml(countryHints)}</span>
      `;

      item.addEventListener('click', (e) => {
        e.stopPropagation();
        setLanguageFilter(opt.code);
      });

      listContainer.appendChild(item);
    }
  }

  selBtn.addEventListener('click', (e) => {
    e.stopPropagation();
    const isOpen = dropdown.style.display === 'flex';
    if (isOpen) {
      dropdown.style.display = 'none';
      selBtn.classList.remove('open');
    } else {
      dropdown.style.display = 'flex';
      selBtn.classList.add('open');
      if (searchInput) {
        searchInput.value = '';
        renderOptions('');
        setTimeout(() => searchInput.focus(), 50);
      }
    }
  });

  if (clearBtn) {
    clearBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      setLanguageFilter('all');
    });
  }

  if (searchInput) {
    searchInput.setAttribute('aria-label', 'Search languages or countries');
    searchInput.addEventListener('keydown', e => {
      if (e.key === 'Escape') {
        e.stopPropagation();
        dropdown.style.display = 'none';
        selBtn.classList.remove('open');
        selBtn.focus();
      }
    });
    searchInput.addEventListener('input', () => {
      renderOptions(searchInput.value);
    });
    searchInput.addEventListener('click', (e) => e.stopPropagation());
  }

  // Close dropdown on outside click
  document.addEventListener('click', (e) => {
    if (!dropdown.contains(e.target) && !selBtn.contains(e.target)) {
      dropdown.style.display = 'none';
      selBtn.classList.remove('open');
    }
  });

  renderOptions();
}

// ==========================================
// 12. RESPONSIVE MOBILE SHEETS
// Move existing buttons, preserving listeners and the application's single state.
const mobileUI = {
  enabled: false,
  menuOpen: false,
  panel: 'collapsed',
  returnPanel: 'collapsed',
  feedScroll: 0,
  placements: [],
  setStreamStatus(live) {
    const status = document.getElementById('mobile-stream-status');
    if (!status) return;
    const text = live ? 'Live' : (navigator.onLine ? 'Connecting' : 'Offline');
    if (status.textContent !== text) status.textContent = text;
    status.dataset.live = String(live);
  },
  setMenu(open, restoreFocus = false) {
    if (!this.enabled) return;
    if (!open && this.menuOpen && document.getElementById('mobile-menu').contains(document.activeElement)) restoreFocus = true;
    this.menuOpen = open;
    document.getElementById('mobile-menu').hidden = !open;
    const button = document.getElementById('btn-mobile-menu');
    button.setAttribute('aria-expanded', String(open));
    button.textContent = open ? 'Close' : 'Menu';
    document.body.classList.toggle('mobile-menu-open', open);
    this.syncPanel();
    if (open) document.querySelector('#mobile-menu button').focus({ preventScroll: true });
    else if (restoreFocus) button.focus({ preventScroll: true });
  },
  syncPanel() {
    if (!this.enabled) return;
    document.body.dataset.mobilePanel = this.panel;
    const expanded = this.panel === 'feed';
    document.getElementById('btn-mobile-feed').setAttribute('aria-expanded', String(expanded));
    document.getElementById('activity-drawer').style.display = 'flex';
    document.getElementById('activity-drawer').inert = this.menuOpen || !['collapsed', 'feed'].includes(this.panel);
    document.getElementById('inspector-panel').inert = this.menuOpen || this.panel !== 'inspector';
    document.getElementById('scoreboard-panel').inert = this.menuOpen || this.panel !== 'scoreboard';
    STATE.feedCollapsed = this.panel !== 'feed';
    // Freeze insertion while reading older edits or inspecting one; keep the map live.
    STATE.feedHoverPaused = this.panel === 'inspector' || (expanded && document.getElementById('feed-container').scrollTop > 0);
    if (STATE.feedHoverPaused || STATE.feedManualPaused) feed.updatePauseBanner();
    else feed.hidePauseBanner();
  },
  toggleFeed() {
    if (this.panel === 'inspector') closeInspector();
    if (STATE.scoreboardOpen) toggleScoreboard(false);
    this.panel = this.panel === 'feed' ? 'collapsed' : 'feed';
    this.syncPanel();
  },
  openPanel(panel) {
    if (!this.enabled || this.panel === panel) return;
    if (['collapsed', 'feed'].includes(this.panel)) {
      this.returnPanel = this.panel;
      this.feedScroll = document.getElementById('feed-container').scrollTop;
    }
    if (panel === 'inspector' && STATE.scoreboardOpen) toggleScoreboard(false);
    if (panel === 'scoreboard' && this.panel === 'inspector') closeInspector();
    this.panel = panel;
    if (panel === 'inspector') document.getElementById('inspect-details').open = false;
    this.setMenu(false);
    this.syncPanel();
    requestAnimationFrame(() => document.getElementById(panel === 'inspector' ? 'btn-close-inspector' : 'btn-close-scoreboard').focus({ preventScroll: true }));
  },
  closePanel(panel) {
    if (!this.enabled || this.panel !== panel) return;
    this.panel = this.returnPanel;
    this.syncPanel();
    document.getElementById('feed-container').scrollTop = this.feedScroll;
    this.syncPanel();
    document.getElementById('btn-mobile-feed').focus({ preventScroll: true });
  },
  init() {
    const remember = (id, destination, label) => {
      const element = document.getElementById(id);
      const marker = document.createComment(`desktop position: ${id}`);
      element.before(marker);
      let caption = null;
      if (label) {
        caption = document.createElement('span');
        caption.className = 'mobile-only';
        caption.textContent = label;
        element.append(caption);
      }
      if (!element.getAttribute('aria-label')) element.setAttribute('aria-label', label || element.textContent.trim());
      this.placements.push({ element, marker, destination });
    };
    ['btn-toggle-georesolved', 'btn-toggle-scoreboard', 'btn-hide-bots', 'btn-zen'].forEach(id => remember(id, 'mobile-menu-actions'));
    remember('btn-audio', 'mobile-menu-actions', 'Sound');
    remember('btn-reset-view', 'mobile-menu-actions', 'Center map');
    remember('btn-fullscreen', 'mobile-menu-actions', 'Fullscreen');
    ['btn-style-dark', 'btn-style-liberty', 'btn-style-carto', 'btn-view-3d'].forEach(id => remember(id, 'mobile-menu-appearance'));
    remember('btn-feed-translate', 'mobile-translate-slot', 'Translate to English');
    const languagePanel = document.getElementById('lang-dropdown-panel');
    const languageMarker = document.createComment('desktop language dropdown position');
    languagePanel.before(languageMarker);
    this.placements.push({ element: languagePanel, marker: languageMarker, destination: 'activity-drawer' });
    document.getElementById('btn-fullscreen').hidden = !document.fullscreenEnabled;
    const toggles = ['btn-toggle-georesolved', 'btn-toggle-scoreboard', 'btn-hide-bots', 'btn-audio', 'btn-feed-translate', 'btn-view-3d', 'btn-style-dark', 'btn-style-liberty', 'btn-style-carto'];
    const syncPressed = () => toggles.forEach(id => {
      const button = document.getElementById(id);
      button.setAttribute('aria-pressed', String(button.classList.contains('active')));
    });
    const observer = new MutationObserver(syncPressed);
    toggles.forEach(id => observer.observe(document.getElementById(id), { attributes: true, attributeFilter: ['class'] }));
    syncPressed();
    const media = window.matchMedia('(max-width: 767px), (max-width: 1023px) and (max-height: 500px) and (pointer: coarse)');
    const updateViewport = () => {
      if (this.enabled) {
        const height = Math.min(document.documentElement.clientHeight, window.visualViewport?.height || window.innerHeight);
        document.documentElement.style.setProperty('--mobile-view-height', `${height}px`);
      }
      else document.documentElement.style.removeProperty('--mobile-view-height');
    };
    const updateLayout = () => {
      if (this.enabled) this.setMenu(false);
      if (media.matches && !this.enabled) this.desktopFeedCollapsed = STATE.feedCollapsed;
      this.enabled = media.matches;
      updateViewport();
      this.placements.forEach(({ element, marker, destination }) => {
        if (this.enabled) document.getElementById(destination).append(element);
        else marker.after(element);
      });
      document.getElementById('inspect-details').open = !this.enabled;
      document.getElementById('btn-close-inspector').textContent = this.enabled ? 'Back' : '✕';
      document.getElementById('btn-close-inspector').setAttribute('aria-label', this.enabled ? 'Back to live edits' : 'Close inspector');
      STATE.feedHoverPaused = false;
      if (this.enabled) {
        this.panel = document.getElementById('inspector-panel').style.display !== 'none' ? 'inspector' : STATE.scoreboardOpen ? 'scoreboard' : 'collapsed';
        this.returnPanel = 'collapsed';
        if (this.panel === 'inspector' && STATE.scoreboardOpen) toggleScoreboard(false);
        this.syncPanel();
      } else {
        delete document.body.dataset.mobilePanel;
        ['activity-drawer', 'inspector-panel', 'scoreboard-panel'].forEach(id => { document.getElementById(id).inert = false; });
        if (this.desktopFeedCollapsed !== undefined) STATE.feedCollapsed = this.desktopFeedCollapsed;
        document.getElementById('activity-drawer').style.display = STATE.feedCollapsed ? 'none' : 'flex';
        document.getElementById('btn-toggle-feed').classList.toggle('active', !STATE.feedCollapsed);
        if (!STATE.feedManualPaused) feed.hidePauseBanner();
      }
      STATE.map?.resize();
    };
    updateLayout();
    media.addEventListener('change', updateLayout);
    window.visualViewport?.addEventListener('resize', updateViewport);
    window.addEventListener('resize', updateViewport);
    document.getElementById('btn-mobile-menu').addEventListener('click', () => this.setMenu(!this.menuOpen));
    document.getElementById('btn-mobile-feed').addEventListener('click', () => this.toggleFeed());
    document.getElementById('btn-feed-pause').addEventListener('click', () => toggleFeedPause());
    document.getElementById('btn-exit-zen').addEventListener('click', () => {
      toggleZenMode();
      document.getElementById('btn-mobile-menu').focus({ preventScroll: true });
    });
    document.getElementById('feed-container').addEventListener('scroll', () => {
      if (this.enabled && this.panel === 'feed') this.syncPanel();
    }, { passive: true });
    document.addEventListener('pointerdown', e => {
      if (this.menuOpen && !e.target.closest('#mobile-menu, #btn-mobile-menu')) this.setMenu(false);
    });
    document.getElementById('btn-reset-view').addEventListener('click', () => this.setMenu(false, true));
    window.addEventListener('offline', () => this.setStreamStatus(false));
  }
};

// ==========================================
// 13. DOM READY INITIALIZATION
// ==========================================
document.addEventListener('DOMContentLoaded', () => {
  initMap();
  mobileUI.init();

  // Audio Toggle
  const btnAudio = document.getElementById('btn-audio');
  if (btnAudio) {
    btnAudio.classList.toggle('active', STATE.audioEnabled);
    btnAudio.title = STATE.audioEnabled
      ? 'Mute Ambient Audio Synth (Hotkey: M)'
      : 'Enable Ambient Audio Synth (Hotkey: M)';

    btnAudio.addEventListener('click', () => {
      setAudioEnabled(!STATE.audioEnabled, !STATE.audioEnabled);
    });
  }

  // Pre-initialize audio engine if enabled
  if (STATE.audioEnabled) {
    audio.init();
  }

  // Separate Fullscreen and Zen Mode Buttons
  document.getElementById('btn-fullscreen').addEventListener('click', toggleFullscreen);
  document.getElementById('btn-zen').addEventListener('click', toggleZenMode);

  document.getElementById('btn-hide-bots').addEventListener('click', () => setBotFilter(!STATE.hideBots));

  // Scoreboard Toggle & Close Buttons
  const btnToggleScoreboard = document.getElementById('btn-toggle-scoreboard');
  if (btnToggleScoreboard) {
    btnToggleScoreboard.addEventListener('click', () => toggleScoreboard());
  }
  const btnCloseScoreboard = document.getElementById('btn-close-scoreboard');
  if (btnCloseScoreboard) {
    btnCloseScoreboard.addEventListener('click', () => toggleScoreboard(false));
  }
  const btnScoreboardReset = document.getElementById('btn-scoreboard-reset');
  if (btnScoreboardReset) {
    btnScoreboardReset.addEventListener('click', () => {
      scoreboard.reset();
      nonBotScoreboard.reset();
      renderScoreboard();
    });
  }

  // Scoreboard Throttled Render Loop (only active when scoreboard is open)
  setInterval(() => {
    if (STATE.scoreboardOpen && STATE.scoreboardDirty) {
      STATE.scoreboardDirty = false;
      renderScoreboard();
    }
  }, 400);

  // Inspector Close Button
  document.getElementById('btn-close-inspector').addEventListener('click', closeInspector);

  // Auto-Translate Toggle Button
  const btnTranslate = document.getElementById('btn-feed-translate');
  if (btnTranslate) {
    btnTranslate.addEventListener('click', toggleAutoTranslate);
  }

  // Initialize Searchable Language Selector
  initLanguageSelector();

  // Georesolved Queries Only Toggle
  const btnToggleGeo = document.getElementById('btn-toggle-georesolved');
  if (btnToggleGeo) {
    btnToggleGeo.addEventListener('click', () => setGeoFilter(!STATE.geoFilterOnly));
  }

  // Drawer Toggle
  const btnToggleFeed = document.getElementById('btn-toggle-feed');
  const drawer = document.getElementById('activity-drawer');
  btnToggleFeed.addEventListener('click', () => {
    if (mobileUI.enabled) { mobileUI.toggleFeed(); return; }
    STATE.feedCollapsed = !STATE.feedCollapsed;
    drawer.style.display = STATE.feedCollapsed ? 'none' : 'flex';
    btnToggleFeed.classList.toggle('active', !STATE.feedCollapsed);
  });

  // Feed Hover Freeze/Pause Handlers.
  // These listen on the drawer, not on #feed-container. The pause banner is a
  // sibling above the container in normal flow, so showing it pushes the
  // container down and out from under a cursor resting in the gap above the
  // first card: mouseleave, banner hides, container springs back, mouseenter,
  // forever. Watching the drawer instead means the hover region cannot be
  // resized by the thing the hover toggles. It also keeps the banner's Resume
  // button reachable, since moving onto the banner no longer counts as leaving.
  const feedHoverRegion = document.getElementById('activity-drawer');
  feedHoverRegion.addEventListener('mouseenter', () => {
    if (mobileUI.enabled || !window.matchMedia('(hover: hover)').matches) return;
    STATE.feedHoverPaused = true;
    feed.updatePauseBanner();
  });
  feedHoverRegion.addEventListener('mouseleave', () => {
    if (mobileUI.enabled) return;
    STATE.feedHoverPaused = false;
    if (!STATE.feedManualPaused) {
      feed.hidePauseBanner();
    }
  });

  // Feed Resume Banner Button
  const btnResumeBanner = document.getElementById('btn-resume-banner');
  if (btnResumeBanner) {
    btnResumeBanner.addEventListener('click', () => toggleFeedPause(false));
  }

  // Expandable Map Themes & 3D Tilt Cluster
  const controlsCluster = document.getElementById('controls-cluster');
  const btnToggleLayers = document.getElementById('btn-toggle-layers');

  if (btnToggleLayers && controlsCluster) {
    btnToggleLayers.addEventListener('click', (e) => {
      e.stopPropagation();
      const isExpanded = controlsCluster.classList.toggle('expanded');
      btnToggleLayers.setAttribute('aria-expanded', isExpanded ? 'true' : 'false');
      btnToggleLayers.classList.toggle('active', isExpanded);
    });

    controlsCluster.addEventListener('click', (e) => {
      e.stopPropagation();
    });

    document.addEventListener('click', () => {
      if (controlsCluster.classList.contains('expanded')) {
        controlsCluster.classList.remove('expanded');
        btnToggleLayers.setAttribute('aria-expanded', 'false');
        btnToggleLayers.classList.remove('active');
      }
    });
  }

  // Basemap Style Switchers
  const btnDark = document.getElementById('btn-style-dark');
  if (btnDark) btnDark.addEventListener('click', () => setMapStyle('dark'));
  const btnLiberty = document.getElementById('btn-style-liberty');
  if (btnLiberty) btnLiberty.addEventListener('click', () => setMapStyle('liberty'));
  const btnCarto = document.getElementById('btn-style-carto');
  if (btnCarto) btnCarto.addEventListener('click', () => setMapStyle('carto'));

  // 3D Pitch View Toggle (Seamless Horizon & Unified Background)
  const btn3d = document.getElementById('btn-view-3d');
  if (btn3d) {
    btn3d.classList.toggle('active', STATE.view3D);
    btn3d.addEventListener('click', () => {
      STATE.view3D = !STATE.view3D;
      btn3d.classList.toggle('active', STATE.view3D);
      document.body.classList.toggle('view-3d', STATE.view3D);

      updateBackgroundFromLoadedStyle();

      STATE.map.easeTo({
        pitch: STATE.view3D ? 50 : 0,
        bearing: STATE.view3D ? -18 : 0,
        duration: 1200
      });
    });
  }
  document.body.classList.toggle('view-3d', STATE.view3D);

  // Center Map View (Moved to top bar)
  const btnResetView = document.getElementById('btn-reset-view');
  if (btnResetView) {
    btnResetView.addEventListener('click', () => {
      STATE.map.flyTo({
        ...getHomeMapView(),
        duration: 1500
      });
    });
  }
});
