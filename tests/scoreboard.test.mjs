import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('../app.js', import.meta.url), 'utf8');
const manager = source.slice(source.indexOf('class ScoreboardManager'), source.indexOf('function setBotFilter'));
const handler = source.slice(source.indexOf('function handleWikiEvent'), source.indexOf('function launchArc'));
function fixture() {
  const callbacks = [], effects = [], queue = [];
  const context = vm.createContext({
    STATE: { hideBots: false, geoFilterOnly: true, selectedLanguage: 'all', rateBuckets: [0], bucketIndex: 0, geoResolvedCount: 0 },
    getCountryFlag: name => name, isIpAddress: () => false,
    getLanguageCentroid: () => [0, 0], resolveOriginCountry: event => event.origin,
    extractCountryFromTarget: resolved => resolved?.country,
    getWikiLanguageCode: wiki => wiki.replace('wiki', ''),
    coordBatcher: { resolve: (_title, _server, callback) => callbacks.push(callback) },
    document: { getElementById: () => null }, updateTelemetryRates: () => {},
    audio: { playEditTone: () => effects.push('sound') },
    launchArc: (...args) => effects.push(args), spawnShockwave: () => effects.push('wave'),
    feed: { enqueue: item => queue.push(item) },
  });
  vm.runInContext(manager + handler + '\nglobalThis.boards = { all: scoreboard, people: nonBotScoreboard };', context);
  return { context, callbacks, effects, queue, ...context.boards };
}
const edit = (origin, target, diff = 1) => ({ originCountry: origin, targetCountry: target, diff });
const event = (bot = false) => ({ type: 'edit', namespace: 0, wiki: 'enwiki', origin: 'France', user: 'Example', title: 'Paris', bot, length: { old: 10, new: 11 } });

test('incoming countries use inbound edges, exclude domestic edits, and include countries outside the leaders', () => {
  const { all } = fixture();
  for (let i = 0; i < 10; i++) all.recordEdit(edit('France', 'France'));
  for (const name of ['Germany', 'Italy']) for (let i = 0; i < 8; i++) all.recordEdit(edit(name, name));
  all.recordEdit(edit('Greece', 'France'));
  all.recordEdit(edit('France', 'Canada'));
  assert.deepEqual(Array.from(all.getTopOriginCountries(3), c => c.name), ['France', 'Germany', 'Italy']);
  assert.deepEqual(Array.from(all.getIncomingCountries('France'), c => [c.name, c.total]), [['Greece', 1]]);
  assert.equal(all.getIncomingCountries('Canada')[0].name, 'France');
});

test('incoming order prioritizes edit counts over points, then uses points and stable ties', () => {
  const { all } = fixture();
  for (let i = 0; i < 3; i++) all.recordEdit(edit('Germany', 'France', -1));
  for (const name of ['Italy', 'Spain', 'Greece']) for (let i = 0; i < 2; i++) all.recordEdit(edit(name, 'France'));
  assert.deepEqual(Array.from(all.getIncomingCountries('France'), c => c.name), ['Germany', 'Italy', 'Spain']);
});

test('a bot resolving after the filter changes updates only the all-edit scoreboard and emits no visible effects', () => {
  const { context, callbacks, effects, queue, all, people } = fixture();
  context.handleWikiEvent(event(true));
  context.STATE.hideBots = true;
  callbacks.shift()({ coords: [1, 1], country: 'Italy' });
  assert.equal(all.totalEdits, 1);
  assert.equal(people.totalEdits, 0);
  assert.equal(context.STATE.rateBuckets[0], 0);
  assert.equal(effects.length, 0);
  assert.equal(queue.length, 0);
});

test('unflagged edits reach both scoreboards and the visible pipeline while bots are hidden', () => {
  const { context, callbacks, effects, queue, all, people } = fixture();
  context.STATE.hideBots = true;
  const change = event(); delete change.bot; change.user = 'NameEndingInBot';
  context.handleWikiEvent(change);
  callbacks.shift()({ coords: [1, 1], country: 'Italy' });
  assert.equal(all.totalEdits, 1);
  assert.equal(people.totalEdits, 1);
  assert.equal(people.getIncomingCountries('Italy')[0].name, 'France');
  assert.equal(context.STATE.rateBuckets[0], 1);
  assert.equal(effects.length, 2);
  assert.equal(queue.length, 1);
});

test('geography and namespace filters still apply to both scoreboards', () => {
  const { context, callbacks, all, people } = fixture();
  context.handleWikiEvent({ ...event(), namespace: 1 });
  assert.equal(callbacks.length, 0);
  context.handleWikiEvent(event()); callbacks.shift()(null);
  assert.equal(all.totalEdits, 0);
  assert.equal(people.totalEdits, 0);
});
