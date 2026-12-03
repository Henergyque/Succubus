'use strict';
// v1.1.0
const express = require('express');
const rateLimit = require('express-rate-limit');
const Database = require('better-sqlite3');
const http = require('http');
const { WebSocketServer } = require('ws');
const path = require('path');
const fs = require('fs');

// ---------- Config (env) ----------
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '3000', 10);
const GAME_TOKEN = process.env.GAME_TOKEN || '';
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const DB_DIR = process.env.DB_DIR || '/data';
const DB_PATH = path.join(DB_DIR, 'telemetry.db');
const UPDATES_DIR = path.join(DB_DIR, 'updates');
try { fs.mkdirSync(UPDATES_DIR, { recursive: true }); } catch(e) {}
const ACTIVE_WINDOW_MS = 2 * 60 * 1000; // session counted "online" if event within 2 min
const DISCORD_WEBHOOK_URL = process.env.DISCORD_WEBHOOK_URL || '';

if (!GAME_TOKEN) console.warn('[boot] GAME_TOKEN env not set; /v1/event will reject everything.');
if (!ADMIN_TOKEN) console.warn('[boot] ADMIN_TOKEN env not set; admin endpoints will reject everything.');

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const isValidUUID = (s) => typeof s === 'string' && UUID_RE.test(s);

// ---------- DB ----------
try { fs.mkdirSync(DB_DIR, { recursive: true }); } catch (e) {}
const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
try { db.exec(`ALTER TABLE announcements ADD COLUMN view_count INTEGER NOT NULL DEFAULT 0`); } catch (e) {}

db.exec(`
CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  player_id TEXT NOT NULL,
  start_ts INTEGER NOT NULL,
  end_ts INTEGER,
  last_seen INTEGER NOT NULL,
  last_map_id INTEGER,
  last_zone TEXT,
  version TEXT,
  platform TEXT,
  game_lang TEXT
);
CREATE INDEX IF NOT EXISTS idx_sessions_last_seen ON sessions(last_seen);
CREATE INDEX IF NOT EXISTS idx_sessions_end_ts ON sessions(end_ts);
CREATE INDEX IF NOT EXISTS idx_sessions_player_id ON sessions(player_id);

CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  player_id TEXT NOT NULL,
  ts INTEGER NOT NULL,
  type TEXT NOT NULL,
  map_id INTEGER,
  zone TEXT,
  payload TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_session ON events(session_id);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
CREATE INDEX IF NOT EXISTS idx_events_type ON events(type);

CREATE TABLE IF NOT EXISTS concurrent_snapshots (
  ts INTEGER PRIMARY KEY,
  count INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
  k TEXT PRIMARY KEY,
  v TEXT
);
CREATE TABLE IF NOT EXISTS bug_reports (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  player_id TEXT,
  error TEXT,
  stack TEXT,
  zone TEXT,
  version TEXT,
  platform TEXT,
  ts INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS discord_links (
  player_id TEXT PRIMARY KEY,
  discord_username TEXT NOT NULL,
  discord_id TEXT,
  linked_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS announcements (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  title TEXT NOT NULL,
  body TEXT NOT NULL,
  url TEXT,
  type TEXT DEFAULT 'info',
  version TEXT,
  expiresAt INTEGER,
  active INTEGER NOT NULL DEFAULT 1,
  created_at INTEGER NOT NULL,
  view_count INTEGER NOT NULL DEFAULT 0
);
/* Les trois tables ci-dessous echappent volontairement a la purge des 30 jours
   qui frappe la table events (voir plus bas la retention). Ce sont des compteurs de
   progression cumulatifs : « combien de joueurs ont eu la fin Chad », « quel
   ennemi tue le plus » n'ont aucun sens sur une fenetre glissante d'un mois.
   Le volume reste minuscule : une ligne par mort, par fin, par choix. */

CREATE TABLE IF NOT EXISTS deaths (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  player_id TEXT NOT NULL,
  session_id TEXT,
  ts INTEGER NOT NULL,
  map_id INTEGER,
  zone TEXT,
  x INTEGER,
  y INTEGER,
  enemy TEXT,
  enemy_instance TEXT,
  game TEXT,
  version TEXT
);

CREATE TABLE IF NOT EXISTS endings (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  player_id TEXT NOT NULL,
  session_id TEXT,
  ts INTEGER NOT NULL,
  ending TEXT NOT NULL,
  favourite TEXT,
  version TEXT
);

CREATE TABLE IF NOT EXISTS gameover_choices (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  player_id TEXT NOT NULL,
  ts INTEGER NOT NULL,
  choice TEXT NOT NULL
);

/* Sondages. Meme logique de retention que les trois tables ci-dessus : un avis
   sur la difficulte ne perime pas au bout d'un mois.

   Particularite : ces deux tables ne contiennent AUCUN player_id, par choix.
   Le jeu envoie une reponse et rien d'autre. Consequence directe : le serveur
   est incapable de savoir qui a deja repondu quoi, donc le dedoublonnage
   « jamais deux fois la meme question » se fait cote jeu, en localStorage.

   La colonne submission est un identifiant tire a chaque envoi, cote serveur, et
   jamais conserve par le client. Elle sert uniquement a regrouper les reponses
   d'un meme formulaire (croiser question 1 x question 2) sans identifier
   personne. */

CREATE TABLE IF NOT EXISTS survey_questions (
  id TEXT PRIMARY KEY,
  spec TEXT NOT NULL,
  active INTEGER NOT NULL DEFAULT 1,
  sort_order INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS survey_answers (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  question_id TEXT NOT NULL,
  answer TEXT NOT NULL,
  submission TEXT NOT NULL,
  ts INTEGER NOT NULL,
  version TEXT,
  lang TEXT,
  platform TEXT
);

/* Bonus ramasses (0.5.1). Une ligne par joueur, par bonus et par version :
   « quelle part des joueurs a trouve le Bonus 7 » se lit en joueurs, pas en
   evenements, et un joueur qui recharge sa partie ne doit pas compter deux
   fois. Le jeu redeclare aussi les bonus deja possedes au chargement d'une
   save, d'ou l'INSERT OR IGNORE sur la cle unique. */
CREATE TABLE IF NOT EXISTS bonuses (
  player_id TEXT NOT NULL,
  bonus INTEGER NOT NULL,
  map_id INTEGER,
  ts INTEGER NOT NULL,
  version TEXT NOT NULL,
  UNIQUE (player_id, bonus, version)
);

/* Progression : une ligne par joueur et par zone atteinte (et par version).
   Hors purge des 30 jours : c'est ce qui permet de dire « X % des joueurs ont
   atteint Trial 2 » sur toute la duree du suivi. */
CREATE TABLE IF NOT EXISTS player_zones (
  player_id TEXT NOT NULL,
  zone TEXT NOT NULL,
  version TEXT NOT NULL,
  first_ts INTEGER NOT NULL,
  UNIQUE (player_id, zone, version)
);

/* Clics sur les liens externes du jeu (Discord / Patreon / Itch de l'ecran
   titre, Patreon de l'ecran de sortie, bouton d'une annonce ou du changelog).
   Hors purge des 30 jours comme les tables ci-dessus : c'est ce qui dit si un
   lien dans une annonce vaut le coup. */
CREATE TABLE IF NOT EXISTS link_clicks (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  player_id TEXT NOT NULL,
  ts INTEGER NOT NULL,
  target TEXT NOT NULL,
  source TEXT,
  announcement_id INTEGER,
  version TEXT
);

/* Paliers de l'histoire (0.5.5) : contrat d'Oneira, fin du Jeu 1, debut et fin
   du Jeu 2, contrat de Saphia, debut du Jeu 3. Une ligne par joueur, palier et
   version : « X % des joueurs ont signe le contrat » se lit en joueurs. Le jeu
   redeclare les paliers deja atteints au chargement d'une save, d'ou la cle
   unique. */
CREATE TABLE IF NOT EXISTS milestones (
  player_id TEXT NOT NULL,
  milestone TEXT NOT NULL,
  version TEXT NOT NULL,
  first_ts INTEGER NOT NULL,
  UNIQUE (player_id, milestone, version)
);

/* Captures a la fin d'un jeu (0.5.5) : valeur de « Capture Jeu N » (v15, v16…)
   au moment ou le joueur termine le jeu N. Seuls ceux qui l'ont fini y sont,
   et un seul releve par joueur, jeu et version (le premier). */
CREATE TABLE IF NOT EXISTS captures (
  player_id TEXT NOT NULL,
  game INTEGER NOT NULL,
  count INTEGER NOT NULL,
  version TEXT NOT NULL,
  ts INTEGER NOT NULL,
  UNIQUE (player_id, game, version)
);

CREATE INDEX IF NOT EXISTS idx_milestones_m ON milestones(milestone);
CREATE INDEX IF NOT EXISTS idx_captures_game ON captures(game);
CREATE INDEX IF NOT EXISTS idx_bonuses_bonus ON bonuses(bonus);
CREATE INDEX IF NOT EXISTS idx_link_clicks_target ON link_clicks(target);
CREATE INDEX IF NOT EXISTS idx_link_clicks_ann ON link_clicks(announcement_id);
CREATE INDEX IF NOT EXISTS idx_bug_reports_ts ON bug_reports(ts);
CREATE INDEX IF NOT EXISTS idx_announcements_created ON announcements(created_at);
CREATE INDEX IF NOT EXISTS idx_deaths_map ON deaths(map_id);
CREATE INDEX IF NOT EXISTS idx_deaths_cell ON deaths(map_id, x, y, enemy);
CREATE INDEX IF NOT EXISTS idx_deaths_enemy ON deaths(enemy);
CREATE INDEX IF NOT EXISTS idx_deaths_ts ON deaths(ts);
CREATE INDEX IF NOT EXISTS idx_endings_ending ON endings(ending);
CREATE INDEX IF NOT EXISTS idx_survey_answers_q ON survey_answers(question_id);
CREATE INDEX IF NOT EXISTS idx_survey_questions_active ON survey_questions(active);
`);

try { db.exec(`ALTER TABLE discord_links ADD COLUMN discord_id TEXT`); } catch(e) {}
try { db.exec(`ALTER TABLE bug_reports ADD COLUMN screenshot TEXT`); } catch(e) {}

/* RGPD — suppression de la colonne `locale`.
   Elle recevait navigator.language, c'est-a-dire la langue du systeme
   d'exploitation du joueur : une donnee prelevee sur sa machine, collectee
   sans finalite declaree. Elle est remplacee par `game_lang`, la langue que
   le joueur choisit lui-meme dans les options du jeu.
   Le DROP efface definitivement les valeurs deja collectees ; c'est
   volontaire, arreter la collecte sans effacer l'existant ne reglerait
   qu'a moitie le probleme. Aucun index ne porte sur cette colonne.
   Les deux instructions sont idempotentes : au redemarrage suivant elles
   echouent silencieusement, la base etant deja a jour. */
try { db.exec(`ALTER TABLE sessions ADD COLUMN game_lang TEXT`); } catch(e) {}
try { db.exec(`ALTER TABLE sessions DROP COLUMN locale`); } catch(e) {}

/* La table `deaths` enregistre desormais CHAQUE capture, pas seulement celle qui
   vide les PV : `fatal` distingue la derniere des precedentes. Les lignes
   anterieures a cette colonne etaient toutes des morts, d'ou le defaut a 1. */
try { db.exec(`ALTER TABLE deaths ADD COLUMN fatal INTEGER NOT NULL DEFAULT 1`); } catch(e) {}

/* Id de l'evenement RPG Maker qui a attrape le joueur. Unique par carte
   seulement : c'est le couple (map_id, enemy_event_id) qui designe un ennemi
   precis. NULL sur les lignes anterieures, et sur les captures dont le
   coupable n'a pas pu etre identifie. */
try { db.exec(`ALTER TABLE deaths ADD COLUMN enemy_event_id INTEGER`); } catch(e) {}

/* ------------------------------------------------------------------
   Filtrage par version du jeu.

   Le dashboard n'affiche qu'une version a la fois : les milliers de joueurs
   restes sur une ancienne noient sinon les chiffres de celle qui vient de
   sortir. La version suivie est une simple cle de meta, et des vues la lisent
   elles-memes : les requetes de lecture passent par les vues et se filtrent
   toutes seules, sans qu'aucune route ait a y penser.

   La carte VERSIONS, elle, interroge les tables brutes : c'est justement son
   role de montrer qui est reste en arriere.
   ------------------------------------------------------------------ */
function addColumnIfMissing(table, column, decl) {
  const cols = db.prepare('PRAGMA table_info(' + table + ')').all();
  if (cols.some((c) => c.name === column)) return;
  db.exec('ALTER TABLE ' + table + ' ADD COLUMN ' + column + ' ' + decl);
  console.log('[migration] ' + table + '.' + column + ' ajoutee');
}

// Ces deux tables sont nees sans version : elles ne pourront etre filtrees
// que pour les lignes ecrites a partir de maintenant.
addColumnIfMissing('gameover_choices', 'version', 'TEXT');
addColumnIfMissing('concurrent_snapshots', 'version', 'TEXT');
// clics sur le bouton « Voir les details » d'une annonce (0.5.1)
addColumnIfMissing('announcements', 'click_count', 'INTEGER NOT NULL DEFAULT 0');

const TRACKED = "(SELECT v FROM meta WHERE k = 'tracked_version')";

/* Editions : la version suivie peut aussi valoir 'demo' (tout ce qui precede la
   0.6, c'est-a-dire la demo jusqu'a la 0.5.5) ou 'full' (0.6.X et apres). Les
   vues se filtrent alors sur l'edition et tous les panneaux suivent sans qu'une
   route ait a y penser. Une version illisible ('unknown', NULL) n'appartient a
   aucune edition. */
const EDITION_FULL_FROM = '0.6';
const EDITIONS = new Set(['demo', 'full']);
function editionOf(v) {
  if (typeof v !== 'string' || !/^\d+(\.\d+)*/.test(v)) return null;
  return String(v).localeCompare(EDITION_FULL_FROM, undefined, { numeric: true }) < 0 ? 'demo' : 'full';
}
/* Memoise : SQLite l'appelle pour chaque session lue, et localeCompare avec
   options est tres lent, alors qu'il n'existe qu'une poignee de versions. */
const _editionCache = new Map();
db.function('sg_edition', { deterministic: true }, (v) => {
  let ed = _editionCache.get(v);
  if (ed === undefined) {
    if (_editionCache.size >= 1000) _editionCache.clear();
    ed = editionOf(v);
    _editionCache.set(v, ed);
  }
  return ed;
});
const versionMatch = (col) => '(' + TRACKED + ' IS NULL OR ' + col + ' = ' + TRACKED +
  ' OR (' + TRACKED + " IN ('demo','full') AND sg_edition(" + col + ') = ' + TRACKED + '))';

/* Recrees a chaque demarrage : si la definition d'une vue change, un simple
   CREATE IF NOT EXISTS garderait silencieusement l'ancienne. */
function defineView(name, body) {
  db.exec('DROP VIEW IF EXISTS ' + name);
  db.exec('CREATE VIEW ' + name + ' AS ' + body);
}

// tables portant directement la version
for (const t of ['sessions', 'deaths', 'endings', 'survey_answers', 'bug_reports', 'gameover_choices', 'bonuses', 'link_clicks', 'player_zones', 'milestones', 'captures']) {
  defineView('v_' + t, 'SELECT x.* FROM ' + t + ' x WHERE ' + versionMatch('x.version'));
}

// les events n'ont pas de version : elle est portee par leur session
defineView('v_events',
  'SELECT e.* FROM events e WHERE ' + TRACKED + ' IS NULL OR e.session_id IN ' +
  '(SELECT s.id FROM sessions s WHERE ' + versionMatch('s.version') + ')');

function trackedVersion() {
  const row = getMeta.get('tracked_version');
  return row && row.v ? row.v : null;
}

const insertEvent = db.prepare(`
  INSERT INTO events (session_id, player_id, ts, type, map_id, zone, payload)
  VALUES (?, ?, ?, ?, ?, ?, ?)
`);

const upsertSessionStart = db.prepare(`
  INSERT INTO sessions (id, player_id, start_ts, last_seen, last_map_id, last_zone, version, platform, game_lang)
  VALUES (@id, @player_id, @ts, @ts, NULL, NULL, @version, @platform, @game_lang)
  ON CONFLICT(id) DO UPDATE SET last_seen=@ts, version=COALESCE(@version, version), platform=COALESCE(@platform, platform), game_lang=COALESCE(@game_lang, game_lang)
`);

const updateSessionTick = db.prepare(`
  UPDATE sessions SET last_seen=@ts, last_map_id=COALESCE(@map_id, last_map_id), last_zone=COALESCE(@zone, last_zone)
  WHERE id=@id
`);

const ensureSessionRow = db.prepare(`
  INSERT OR IGNORE INTO sessions (id, player_id, start_ts, last_seen, last_map_id, last_zone)
  VALUES (@id, @player_id, @ts, @ts, @map_id, @zone)
`);

const endSession = db.prepare(`
  UPDATE sessions SET end_ts=@ts, last_seen=@ts, last_map_id=COALESCE(@map_id, last_map_id), last_zone=COALESCE(@zone, last_zone)
  WHERE id=@id
`);

const insertDeath = db.prepare(`
  INSERT INTO deaths (player_id, session_id, ts, map_id, zone, x, y, enemy, enemy_instance, game, version, fatal, enemy_event_id)
  VALUES (@player_id, @session_id, @ts, @map_id, @zone, @x, @y, @enemy, @enemy_instance, @game, @version, @fatal, @enemy_event_id)
`);

const insertEnding = db.prepare(`
  INSERT INTO endings (player_id, session_id, ts, ending, favourite, version)
  VALUES (@player_id, @session_id, @ts, @ending, @favourite, @version)
`);

const insertGameoverChoice = db.prepare(`
  INSERT INTO gameover_choices (player_id, ts, choice, version) VALUES (@player_id, @ts, @choice, @version)
`);

const insertBonus = db.prepare(`
  INSERT OR IGNORE INTO bonuses (player_id, bonus, map_id, ts, version)
  VALUES (@player_id, @bonus, @map_id, @ts, @version)
`);

const insertPlayerZone = db.prepare(`
  INSERT OR IGNORE INTO player_zones (player_id, zone, version, first_ts)
  VALUES (?, ?, ?, ?)
`);

const insertLinkClick = db.prepare(`
  INSERT INTO link_clicks (player_id, ts, target, source, announcement_id, version)
  VALUES (@player_id, @ts, @target, @source, @announcement_id, @version)
`);

const incrementClickCount = db.prepare(`UPDATE announcements SET click_count = click_count + 1 WHERE id = ?`);

const insertMilestone = db.prepare(`
  INSERT OR IGNORE INTO milestones (player_id, milestone, version, first_ts) VALUES (?, ?, ?, ?)
`);
const insertCaptures = db.prepare(`
  INSERT OR IGNORE INTO captures (player_id, game, count, version, ts) VALUES (?, ?, ?, ?, ?)
`);

// paliers, dans l'ordre de l'histoire : tout autre identifiant est ignore
const MILESTONES = ['contrat_oneira', 'fin_jeu1', 'debut_jeu2', 'fin_jeu2', 'contrat_saphia', 'debut_jeu3', 'fin_06x'];
const MILESTONE_SET = new Set(MILESTONES);

// liens que le jeu sait ouvrir : tout le reste est ignore plutot que stocke
const LINK_TARGETS = new Set(['discord', 'patreon', 'itch', 'announcement', 'changelog']);

// ---------- Sondages ----------
const getActiveQuestions = db.prepare(`SELECT id, spec FROM survey_questions WHERE active = 1 ORDER BY sort_order, created_at`);
const getAllQuestions = db.prepare(`
  SELECT q.id, q.spec, q.active, q.sort_order, q.created_at,
         (SELECT COUNT(DISTINCT submission) FROM v_survey_answers a WHERE a.question_id = q.id) AS responses
  FROM survey_questions q ORDER BY q.sort_order, q.created_at
`);
const getQuestion = db.prepare(`SELECT id, spec, active FROM survey_questions WHERE id = ?`);
const upsertQuestion = db.prepare(`
  INSERT INTO survey_questions (id, spec, active, sort_order, created_at)
  VALUES (@id, @spec, @active, @sort_order, @created_at)
  ON CONFLICT(id) DO UPDATE SET spec=excluded.spec, active=excluded.active, sort_order=excluded.sort_order
`);
const deleteQuestion = db.prepare(`DELETE FROM survey_questions WHERE id = ?`);
const deleteAnswersOf = db.prepare(`DELETE FROM survey_answers WHERE question_id = ?`);
const insertAnswer = db.prepare(`
  INSERT INTO survey_answers (question_id, answer, submission, ts, version, lang, platform)
  VALUES (@question_id, @answer, @submission, @ts, @version, @lang, @platform)
`);

const getMeta = db.prepare(`SELECT v FROM meta WHERE k=?`);
const setMeta = db.prepare(`INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`);

const getAnnouncement = db.prepare(`SELECT id, title, body, url, type, version, expiresAt, created_at, view_count, click_count FROM announcements WHERE active = 1 ORDER BY created_at DESC LIMIT 1`);
const incrementViewCount = db.prepare(`UPDATE announcements SET view_count = view_count + 1 WHERE id = ?`);
const insertAnnouncement = db.prepare(`INSERT INTO announcements (title, body, url, type, version, expiresAt, active, created_at) VALUES (?, ?, ?, ?, ?, ?, 1, ?)`);
const deactivateAnnouncements = db.prepare(`UPDATE announcements SET active = 0 WHERE active = 1`);
const getChangelog = db.prepare(`SELECT id, title, body, url, version, created_at FROM announcements ORDER BY created_at DESC LIMIT 20`);

function currentAnnouncement() {
  const row = getAnnouncement.get();
  if (!row) return null;
  if (row.expiresAt && row.expiresAt < Date.now()) return null;
  return {
    id: row.id,
    title: row.title,
    body: row.body,
    url: row.url,
    type: row.type,
    version: row.version,
    expiresAt: row.expiresAt,
    createdAt: row.created_at,
    viewCount: row.view_count || 0,
    clickCount: row.click_count || 0
  };
}

function publishAnnouncement({ title, body, url, type, version, expiresAt }) {
  deactivateAnnouncements.run();
  insertAnnouncement.run(
    String(title || '').slice(0, 128),
    String(body || '').slice(0, 2048),
    url ? String(url).slice(0, 1024) : null,
    String(type || 'info').slice(0, 32),
    version ? String(version).slice(0, 32) : null,
    expiresAt ? parseInt(expiresAt, 10) : null,
    Date.now()
  );
}

// ---------- App ----------
const app = express();
app.set('trust proxy', 1);

// CORS — allow all origins so Android/Cordova (null origin from file://) can reach the server
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Game-Token, Authorization');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

app.use(express.json({ limit: '5mb' }));

const eventLimiter = rateLimit({ windowMs: 60 * 1000, max: 120 });
const gameLimiter  = rateLimit({ windowMs: 60 * 1000, max: 30 });
/* Le dashboard interroge une quinzaine de panneaux en continu : a 60 req/min il
   depassait son propre quota en regime normal, et les panneaux rejetes
   echouaient en silence. Ces routes exigent deja le token admin, le limiteur
   est la contre le brute force, pas contre le proprietaire. */
const adminLimiter = rateLimit({ windowMs: 60 * 1000, max: 600 });

app.get('/health', (req, res) => res.json({ ok: true, uptimeSec: Math.round(process.uptime()) }));

// ---------- Ingest ----------

// borne une chaine venue du jeu, ou null si vide
function txt(v, max) {
  if (v === undefined || v === null) return null;
  const s = String(v).slice(0, max);
  return s === '' ? null : s;
}
function num(v) { return Number.isFinite(v) ? parseInt(v, 10) : null; }

// la version n'est envoyee qu'au session_start ; on la retrouve sur la session
// pour pouvoir dire plus tard « cette fin a ete obtenue en 0.4.1 »
const getSessionVersion = db.prepare(`SELECT version FROM sessions WHERE id = ?`);

app.post('/v1/event', eventLimiter, (req, res) => {
  if (!GAME_TOKEN || req.get('X-Game-Token') !== GAME_TOKEN) {
    return res.status(401).json({ error: 'invalid token' });
  }
  const body = req.body || {};
  const events = Array.isArray(body.events) ? body.events : [];
  if (events.length === 0) return res.json({ ok: true, accepted: 0 });
  if (events.length > 50) return res.status(413).json({ error: 'batch too large' });

  const now = Date.now();
  let dirtyTypes = new Set();

  const tx = db.transaction((list) => {
    for (const e of list) {
      if (!e || typeof e !== 'object') continue;
      const sid = String(e.sessionId || '').slice(0, 64);
      const pid = String(e.playerId || '').slice(0, 64);
      const type = String(e.type || '').slice(0, 32);
      if (!sid || !pid || !type) continue;
      if (!isValidUUID(pid)) continue;
      const ts = Math.min(now, Math.max(now - 24*3600*1000, parseInt(e.ts || now, 10)));
      const mapId = Number.isFinite(e.mapId) ? parseInt(e.mapId, 10) : null;
      const zone = e.zone ? String(e.zone).slice(0, 32) : null;
      const payload = JSON.stringify(e);

      insertEvent.run(sid, pid, ts, type, mapId, zone, payload);

      if (type === 'session_start') {
        upsertSessionStart.run({
          id: sid, player_id: pid, ts,
          version: e.version ? String(e.version).slice(0, 32) : null,
          platform: e.platform ? String(e.platform).slice(0, 32) : null,
          // code a deux lettres choisi dans les options du jeu (en, fr, ru, ko, ja, zh)
          game_lang: e.lang ? String(e.lang).toLowerCase().slice(0, 8) : null
        });
      } else if (type === 'session_end') {
        ensureSessionRow.run({ id: sid, player_id: pid, ts, map_id: mapId, zone });
        endSession.run({ id: sid, ts, map_id: mapId, zone });
      } else {
        ensureSessionRow.run({ id: sid, player_id: pid, ts, map_id: mapId, zone });
        updateSessionTick.run({ id: sid, ts, map_id: mapId, zone });
      }

      if (zone && zone !== 'unknown') {
        const zvrow = getSessionVersion.get(sid);
        insertPlayerZone.run(pid, zone, (zvrow && zvrow.version) || 'unknown', ts);
      }

      /* Progression cumulative. Ces trois types passent aussi par le tick de
         session ci-dessus (branche `else`) : on ne remplace rien, on ajoute une
         ligne dans la table dediee qui, elle, survit a la purge des 30 jours. */
      if (type === 'death') {
        const vrow = getSessionVersion.get(sid);
        insertDeath.run({
          player_id: pid, session_id: sid, ts,
          map_id: mapId, zone,
          x: num(e.x), y: num(e.y),
          enemy: txt(e.enemy, 48),
          enemy_instance: txt(e.enemyInstance, 64),
          game: txt(e.game, 16),
          version: vrow ? vrow.version : null,
          /* Absent = client anterieur au suivi des captures, qui n'envoyait que
             les morts : on le compte donc comme fatal. */
          fatal: (e.fatal === undefined || e.fatal) ? 1 : 0,
          enemy_event_id: num(e.enemyId)
        });
        broadcastCapture();
      } else if (type === 'ending') {
        const vrow = getSessionVersion.get(sid);
        const ending = txt(e.ending, 32);
        if (ending) {
          insertEnding.run({
            player_id: pid, session_id: sid, ts,
            ending,
            favourite: txt(e.favourite, 32),
            version: vrow ? vrow.version : null
          });
        }
      } else if (type === 'gameover_choice') {
        const choice = txt(e.choice, 16);
        if (choice) {
          const gvrow = getSessionVersion.get(sid);
          insertGameoverChoice.run({ player_id: pid, ts, choice, version: gvrow ? gvrow.version : null });
        }
      } else if (type === 'bonus' || type === 'bonus_sync') {
        /* `bonus` : ramasse a l'instant. `bonus_sync` : deja possedes dans la
           save qu'on vient de charger. Meme table, la cle unique absorbe les
           redites. Version manquante = session sans session_start, inclassable
           dans les vues mais pas une raison de perdre la ligne. */
        const bvrow = getSessionVersion.get(sid);
        const version = (bvrow && bvrow.version) || 'unknown';
        const list = type === 'bonus' ? [e.bonus] : (Array.isArray(e.bonuses) ? e.bonuses.slice(0, 50) : []);
        for (const b of list) {
          const n = num(b);
          if (n === null || n < 1 || n > 99) continue;
          insertBonus.run({ player_id: pid, bonus: n, map_id: type === 'bonus' ? mapId : null, ts, version });
        }
      } else if (type === 'link_click') {
        const target = txt(e.target, 16);
        if (target && LINK_TARGETS.has(target)) {
          const lvrow = getSessionVersion.get(sid);
          const annId = num(e.announcementId);
          insertLinkClick.run({
            player_id: pid, ts, target,
            source: txt(e.source, 16),
            announcement_id: annId,
            version: lvrow ? lvrow.version : null
          });
          if (annId !== null) incrementClickCount.run(annId);
        }
      } else if (type === 'milestone' || type === 'milestone_sync') {
        /* `milestone` : atteint a l'instant. `milestone_sync` : deja atteints
           dans la save qu'on vient de charger. La cle unique absorbe les redites. */
        const mvrow = getSessionVersion.get(sid);
        const version = (mvrow && mvrow.version) || 'unknown';
        const list = type === 'milestone' ? [e.milestone] : (Array.isArray(e.milestones) ? e.milestones.slice(0, 20) : []);
        for (const m of list) {
          const id = txt(m, 32);
          if (id && MILESTONE_SET.has(id)) insertMilestone.run(pid, id, version, ts);
        }
      } else if (type === 'captures') {
        const game = num(e.game), count = num(e.count);
        if (game !== null && game >= 1 && game <= 9 && count !== null && count >= 0 && count <= 100000) {
          const cvrow = getSessionVersion.get(sid);
          insertCaptures.run(pid, game, count, (cvrow && cvrow.version) || 'unknown', ts);
        }
      }

      dirtyTypes.add(type);
    }
  });
  tx(events);

  scheduleBroadcast();
  res.json({ ok: true, accepted: events.length });
});

// ---------- Live endpoint (for dashboard polling fallback) ----------
app.get('/v1/live', adminLimiter, requireAdmin, (req, res) => {
  res.json({ live: liveStats() });
});

// ---------- Admin auth ----------
function requireAdmin(req, res, next) {
  const h = req.get('Authorization') || '';
  if (!ADMIN_TOKEN || h !== `Bearer ${ADMIN_TOKEN}`) {
    return res.status(401).json({ error: 'unauthorized' });
  }
  next();
}

// ---------- Stats queries ----------
/* Le record etait un simple compteur en base : decoupe par version, il repart
   de zero pour chacune et n'affiche plus que le pic observe depuis. Le vrai
   pic se recalcule depuis les sessions — un balayage des ouvertures et des
   fermetures, en gardant le maximum de la somme courante. Memoise, parce que
   liveStats tourne toutes les cinq secondes. */
let _peakCache = { key: null, value: 0, at: 0 };
function historicalPeak(version) {
  const key = version || '';
  if (_peakCache.key === key && Date.now() - _peakCache.at < 5 * 60 * 1000) return _peakCache.value;
  let peak = 0;
  try {
    const row = db.prepare(`
      SELECT MAX(running) AS peak FROM (
        SELECT SUM(d) OVER (ORDER BY t, d DESC ROWS UNBOUNDED PRECEDING) AS running
        FROM (
          SELECT start_ts AS t, 1 AS d FROM v_sessions
          UNION ALL
          SELECT COALESCE(end_ts, last_seen) AS t, -1 AS d FROM v_sessions
        )
      )
    `).get();
    peak = (row && row.peak) || 0;
  } catch (e) {}
  _peakCache = { key, value: peak, at: Date.now() };
  return peak;
}

function liveStats() {
  const cutoff = Date.now() - ACTIVE_WINDOW_MS;
  const rows = db.prepare(`
    SELECT id, last_zone AS zone, last_map_id AS mapId
    FROM v_sessions
    WHERE last_seen >= ? AND end_ts IS NULL
  `).all(cutoff);

  const byZone = {};
  const byMap = {};
  for (const r of rows) {
    const z = r.zone || 'unknown';
    byZone[z] = (byZone[z] || 0) + 1;
    if (r.mapId != null) byMap[r.mapId] = (byMap[r.mapId] || 0) + 1;
  }
  /* Un record par version : celui de la 0.3.2, bati sur des milliers de
     joueurs, ecraserait sinon celui de la version qui vient de sortir. */
  const tv = trackedVersion();
  const recordKey = tv ? 'record_concurrent:' + tv : 'record_concurrent';
  const recordRow = getMeta.get(recordKey);
  const record = recordRow ? parseInt(recordRow.v, 10) : 0;
  const totalUniques = db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_sessions`).get().n;

  if (rows.length > record) setMeta.run(recordKey, String(rows.length));

  return {
    totalOnline: rows.length,
    byZone,
    byMap,
    record: Math.max(record, historicalPeak(tv), rows.length),
    totalUniques
  };
}

// rangeMs = Infinity : depuis toujours (les sessions ne sont jamais purgees)
function dropoffStats(rangeMs) {
  const since = Number.isFinite(rangeMs) ? Date.now() - rangeMs : 0;
  const ended = db.prepare(`
    SELECT last_zone AS zone, last_map_id AS mapId, COUNT(*) AS n
    FROM v_sessions
    WHERE COALESCE(end_ts, last_seen) >= ?
      AND (end_ts IS NOT NULL OR last_seen < ?)
    GROUP BY last_zone, last_map_id
  `).all(since, Date.now() - ACTIVE_WINDOW_MS);

  const byZone = {}, byMap = {};
  for (const r of ended) {
    if (r.zone) byZone[r.zone] = (byZone[r.zone] || 0) + r.n;
    if (r.mapId != null) byMap[r.mapId] = (byMap[r.mapId] || 0) + r.n;
  }
  const toSorted = (obj) => Object.entries(obj).map(([k, v]) => ({ key: k, count: v })).sort((a, b) => b.count - a.count).slice(0, 10);
  return { byZone: toSorted(byZone), byMap: toSorted(byMap) };
}

/* La courbe se deduit des sessions plutot que des releves minute par minute.
   Les releves ne portaient pas de version — et les estampiller avec la version
   affichee aurait fait dependre l'historique de ce que l'operateur regardait au
   moment du releve. Les sessions, elles, portent leur version depuis toujours :
   la courbe d'une ancienne version reste donc consultable retroactivement.

   Une session compte dans un intervalle si elle en chevauche une partie. Sa fin
   est end_ts quand elle s'est fermee proprement, sinon le dernier signe de vie. */
function concurrentHistory(rangeMs, bucketMs) {
  /* Une seule lecture des sessions : +1 a l'intervalle d'ouverture, -1 apres
     celui de fermeture, puis somme courante. L'ancienne version relisait toutes
     les sessions pour CHAQUE point et figeait le serveur pres d'une minute en
     filtre demo / full. */
  const now = Date.now();
  const since = Math.floor((now - rangeMs) / bucketMs) * bucketMs;
  const n = Math.floor((now - since) / bucketMs) + 1;
  const delta = new Array(n + 1).fill(0);
  const sessions = db.prepare(`
    SELECT start_ts AS a, COALESCE(end_ts, last_seen) AS z
    FROM v_sessions
    WHERE COALESCE(end_ts, last_seen) >= ? AND start_ts < ?
  `).iterate(since, since + n * bucketMs);
  for (const s of sessions) {
    const from = Math.max(0, Math.floor((s.a - since) / bucketMs));
    const to = Math.min(n - 1, Math.floor((s.z - since) / bucketMs));
    if (to >= from) { delta[from]++; delta[to + 1]--; }
  }
  const points = [];
  let running = 0;
  for (let k = 0; k < n; k++) {
    running += delta[k];
    points.push({ bucket: since + k * bucketMs, count: running });
  }
  return points;
}

const LATEST_DASHBOARD_VERSION = process.env.DASHBOARD_LATEST_VERSION || '1.0.0';
const DASHBOARD_RELEASE_URL = process.env.DASHBOARD_RELEASE_URL || '';
const DASHBOARD_RELEASE_NOTES = process.env.DASHBOARD_RELEASE_NOTES || '';

app.get('/v1/version', adminLimiter, requireAdmin, (req, res) => {
  res.json({
    latest: LATEST_DASHBOARD_VERSION,
    url: DASHBOARD_RELEASE_URL,
    notes: DASHBOARD_RELEASE_NOTES
  });
});

app.get('/v1/announcement', gameLimiter, (req, res) => {
  const authHeader = req.get('Authorization') || '';
  const gameToken = req.get('X-Game-Token') || '';
  const isAdmin = ADMIN_TOKEN && authHeader === `Bearer ${ADMIN_TOKEN}`;
  const isGame = GAME_TOKEN && gameToken === GAME_TOKEN;
  if (!isAdmin && !isGame) return res.status(401).json({ error: 'unauthorized' });
  res.json({ announcement: currentAnnouncement() });
});

app.post('/v1/announcement/:id/view', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  if (!GAME_TOKEN || gameToken !== GAME_TOKEN) return res.status(401).json({ error: 'unauthorized' });
  const id = parseInt(req.params.id, 10);
  if (!Number.isFinite(id)) return res.status(400).json({ error: 'invalid id' });
  incrementViewCount.run(id);
  res.json({ ok: true });
});

app.post('/v1/announcement', adminLimiter, requireAdmin, (req, res) => {
  const body = req.body || {};
  if (!body.title || !body.body) {
    return res.status(400).json({ error: 'title and body are required' });
  }
  publishAnnouncement(body);
  if (DISCORD_WEBHOOK_URL) {
    const embed = {
      embeds: [{
        title: body.title,
        description: body.body,
        color: 0x9B2CB8,
        footer: { text: 'Succubus Games — Kutushmurf' },
        timestamp: new Date().toISOString(),
        ...(body.url ? { url: body.url } : {}),
      }]
    };
    fetch(DISCORD_WEBHOOK_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(embed),
    }).catch(err => console.error('[webhook] Discord post failed:', err.message));
  }
  res.json({ ok: true, announcement: currentAnnouncement() });
});

app.delete('/v1/announcement', adminLimiter, requireAdmin, (req, res) => {
  deactivateAnnouncements.run();
  res.json({ ok: true });
});

app.delete('/v1/changelog', adminLimiter, requireAdmin, (req, res) => {
  db.prepare('DELETE FROM announcements').run();
  res.json({ ok: true });
});

// ---------- Game auto-update ----------
app.get('/v1/game/update', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  if (!GAME_TOKEN || gameToken !== GAME_TOKEN) return res.status(401).json({ error: 'unauthorized' });
  const row = getMeta.get('game_update_manifest');
  if (!row) return res.json({ manifest: null });
  try {
    const manifest = JSON.parse(row.v);
    if (!manifest) return res.json({ manifest: null });
    if (manifest.hosted && Array.isArray(manifest.files)) {
      const baseUrl = `${req.protocol}://${req.get('host')}`;
      manifest.files = manifest.files.map(f => ({
        path: f.path,
        url: `${baseUrl}/v1/game/update/files/${f.filename.split('/').map(encodeURIComponent).join('/')}`,
        sha256: f.sha256
      }));
      delete manifest.hosted;
    }
    res.json({ manifest });
  } catch(e) { res.json({ manifest: null }); }
});

app.get('/v1/game/update/admin', adminLimiter, requireAdmin, (req, res) => {
  const row = getMeta.get('game_update_manifest');
  if (!row) return res.json({ manifest: null });
  try { res.json({ manifest: JSON.parse(row.v) }); }
  catch(e) { res.json({ manifest: null }); }
});

app.get('/v1/game/update/files/*', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  if (!GAME_TOKEN || gameToken !== GAME_TOKEN) return res.status(401).json({ error: 'unauthorized' });
  const relative = (req.params[0] || '').replace(/\.\./g, '');
  const filePath = path.resolve(path.join(UPDATES_DIR, relative));
  if (!filePath.startsWith(path.resolve(UPDATES_DIR))) return res.status(403).json({ error: 'forbidden' });
  if (!fs.existsSync(filePath)) return res.status(404).json({ error: 'not found' });
  res.sendFile(filePath);
});

app.post('/v1/game/update', adminLimiter, requireAdmin, (req, res) => {
  const body = req.body || {};

  // New format from dashboard: { version, files: [{ name, path, content (base64) }] }
  if (body.version && Array.isArray(body.files) && body.files.length > 0 && body.files[0].content) {
    const version = String(body.version).trim();
    if (!version) return res.status(400).json({ error: 'version is required' });
    const manifestFiles = [];
    for (const f of body.files) {
      const name = path.basename(String(f.name || ''));
      const filePath = String(f.path || 'www/js/plugins/' + name).replace(/\.\./g, '').replace(/\\/g, '/');
      if (!name || !filePath) continue;
      const buf = Buffer.from(f.content, 'base64');
      const sha256 = crypto.createHash('sha256').update(buf).digest('hex');
      const dest = path.join(UPDATES_DIR, filePath);
      fs.mkdirSync(path.dirname(dest), { recursive: true });
      fs.writeFileSync(dest, buf);
      manifestFiles.push({ path: filePath, filename: filePath, sha256 });
    }
    if (manifestFiles.length === 0) return res.status(400).json({ error: 'no valid files' });
    const manifest = { version, files: manifestFiles, hosted: true };
    setMeta.run('game_update_manifest', JSON.stringify(manifest));
    return res.json({ ok: true, manifest });
  }

  // Old format from set-update.js: { manifest: { version, files: [{ path, url, sha256 }] } }
  const { manifest } = body;
  if (!manifest || !manifest.version || !Array.isArray(manifest.files))
    return res.status(400).json({ error: 'invalid manifest' });
  setMeta.run('game_update_manifest', JSON.stringify(manifest));
  res.json({ ok: true, manifest });
});

app.delete('/v1/game/update', adminLimiter, requireAdmin, (req, res) => {
  setMeta.run('game_update_manifest', 'null');
  try { fs.rmSync(UPDATES_DIR, { recursive: true, force: true }); fs.mkdirSync(UPDATES_DIR, { recursive: true }); } catch(e) {}
  res.json({ ok: true });
});

app.get('/v1/changelog', gameLimiter, (req, res) => {
  const authHeader = req.get('Authorization') || '';
  const gameToken = req.get('X-Game-Token') || '';
  const isAdmin = ADMIN_TOKEN && authHeader === `Bearer ${ADMIN_TOKEN}`;
  const isGame = GAME_TOKEN && gameToken === GAME_TOKEN;
  if (!isAdmin && !isGame) return res.status(401).json({ error: 'unauthorized' });
  const rows = getChangelog.all();
  res.json({ changelog: rows.map(r => ({ id: r.id, title: r.title, body: r.body, url: r.url, version: r.version, createdAt: r.created_at })) });
});

// ---------- Sondages ----------

const SURVEY_TYPES = ['choice', 'multi', 'scale'];
const SCALE_MAX = 5;

/* Une spec mal formee publiee depuis le dashboard casserait la fenetre du jeu
   chez tous les joueurs a la fois — donc on valide a la publication, pas a la
   lecture. Renvoie une chaine d'erreur, ou null si tout va bien. */
function validateQuestionSpec(spec) {
  if (!spec || typeof spec !== 'object') return 'spec must be an object';
  if (!/^[a-z0-9][a-z0-9-]{0,47}$/.test(String(spec.id || ''))) {
    return 'id must be a slug: lowercase, digits and dashes, 48 chars max';
  }
  if (SURVEY_TYPES.indexOf(spec.type) === -1) return 'type must be choice, multi or scale';

  // L'anglais est le repli de toutes les autres langues : sans lui, un joueur
  // coreen sur une question non traduite verrait une fenetre vide.
  const label = spec.label;
  if (!label || typeof label !== 'object' || !String(label.en || '').trim()) {
    return 'label.en is required (it is the fallback for every other language)';
  }

  if (spec.type === 'scale') return null;

  if (!Array.isArray(spec.options) || spec.options.length < 2) return 'at least 2 options are required';
  if (spec.options.length > 8) return '8 options maximum (the window would overflow)';
  const seen = new Set();
  for (const o of spec.options) {
    if (!o || !/^[a-z0-9][a-z0-9-]{0,31}$/.test(String(o.id || ''))) return 'each option needs a slug id';
    if (seen.has(o.id)) return 'duplicate option id: ' + o.id;
    seen.add(o.id);
    if (!o.label || !String(o.label.en || '').trim()) return 'option ' + o.id + ' needs an English label';
  }
  return null;
}

// Une reponse valide pour cette question ? On borne ici, jamais a l'affichage.
function isValidAnswer(spec, answer) {
  const s = String(answer);
  if (spec.type === 'scale') {
    const n = parseInt(s, 10);
    return String(n) === s && n >= 1 && n <= SCALE_MAX;
  }
  return (spec.options || []).some(o => o.id === s);
}

function parseSpec(row) {
  try { return JSON.parse(row.spec); } catch (e) { return null; }
}

app.get('/v1/survey', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  const isAdmin = ADMIN_TOKEN && (req.get('Authorization') || '') === `Bearer ${ADMIN_TOKEN}`;
  if (!isAdmin && (!GAME_TOKEN || gameToken !== GAME_TOKEN)) return res.status(401).json({ error: 'unauthorized' });
  /* Le pool ENTIER, et non « la prochaine question pour toi ». C'est ce qui
     permet au jeu de filtrer ce qu'il a deja repondu sans jamais avoir a le
     dire au serveur : l'anonymat tient a ce detail. Le volume est negligeable. */
  const questions = getActiveQuestions.all().map(parseSpec).filter(Boolean);
  res.json({ questions });
});

app.post('/v1/survey/answer', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  if (!GAME_TOKEN || gameToken !== GAME_TOKEN) return res.status(401).json({ error: 'unauthorized' });

  const b = req.body || {};
  const answers = Array.isArray(b.answers) ? b.answers : [];
  if (answers.length === 0) return res.status(400).json({ error: 'no answers' });
  if (answers.length > 20) return res.status(413).json({ error: 'too many answers' });

  const now = Date.now();
  const submission = crypto.randomUUID();
  const meta = {
    version: txt(b.version, 32),
    lang: txt(b.lang, 8),
    platform: txt(b.platform, 32)
  };

  let accepted = 0;
  const rejected = [];
  const tx = db.transaction((list) => {
    for (const a of list) {
      if (!a || typeof a !== 'object') continue;
      const qid = txt(a.questionId, 48);
      if (!qid) continue;
      const row = getQuestion.get(qid);
      // Question inconnue ou desactivee : on refuse plutot que d'accumuler des
      // lignes orphelines que personne ne saura jamais interpreter.
      if (!row || !row.active) { rejected.push(qid); continue; }
      const spec = parseSpec(row);
      if (!spec) { rejected.push(qid); continue; }
      if (!isValidAnswer(spec, a.answer)) { rejected.push(qid); continue; }
      insertAnswer.run({
        question_id: qid, answer: String(a.answer).slice(0, 32),
        submission, ts: now, ...meta
      });
      accepted++;
    }
  });
  tx(answers);

  if (accepted === 0) return res.status(400).json({ error: 'no valid answer', rejected });
  res.json({ ok: true, accepted, rejected });
});

app.get('/v1/survey/admin', adminLimiter, requireAdmin, (req, res) => {
  const questions = getAllQuestions.all().map(r => {
    const spec = parseSpec(r);
    return spec ? { ...spec, active: !!r.active, sortOrder: r.sort_order, createdAt: r.created_at, responses: r.responses } : null;
  }).filter(Boolean);
  res.json({ questions });
});

app.post('/v1/survey/question', adminLimiter, requireAdmin, (req, res) => {
  const spec = req.body || {};
  const err = validateQuestionSpec(spec);
  if (err) return res.status(400).json({ error: err });

  const existing = getQuestion.get(spec.id);
  const active = spec.active === false ? 0 : 1;
  const sortOrder = Number.isFinite(spec.sortOrder) ? parseInt(spec.sortOrder, 10) : 0;
  /* Le slug est la cle : reediter une question la met a jour sans la reposer aux
     joueurs qui y ont deja repondu. Changer le SENS d'une question impose donc
     de changer son slug, sinon les anciennes reponses se melangent aux neuves. */
  const stored = { id: spec.id, type: spec.type, label: spec.label };
  if (spec.type === 'scale') {
    if (spec.lowLabel) stored.lowLabel = spec.lowLabel;
    if (spec.highLabel) stored.highLabel = spec.highLabel;
  } else {
    stored.options = spec.options;
  }
  // created_at est absent du DO UPDATE : sur conflit la valeur d'origine reste,
  // donc on peut passer maintenant sans risque d'ecraser la date de creation.
  upsertQuestion.run({
    id: spec.id, spec: JSON.stringify(stored), active, sort_order: sortOrder, created_at: Date.now()
  });
  res.json({ ok: true, created: !existing });
});

app.delete('/v1/survey/question/:id', adminLimiter, requireAdmin, (req, res) => {
  const id = String(req.params.id || '');
  const tx = db.transaction(() => {
    deleteAnswersOf.run(id);
    return deleteQuestion.run(id);
  });
  const info = tx();
  if (!info.changes) return res.status(404).json({ error: 'not found' });
  res.json({ ok: true });
});

app.get('/v1/stats/survey', adminLimiter, requireAdmin, (req, res) => {
  const rows = getAllQuestions.all();
  const results = [];
  for (const r of rows) {
    const spec = parseSpec(r);
    if (!spec) continue;
    const counts = db.prepare(`
      SELECT answer, COUNT(*) AS n FROM v_survey_answers WHERE question_id = ? GROUP BY answer
    `).all(r.id);
    const byLang = db.prepare(`
      SELECT COALESCE(NULLIF(lang, ''), 'unknown') AS lang, COUNT(DISTINCT submission) AS n
      FROM v_survey_answers WHERE question_id = ? GROUP BY lang ORDER BY n DESC
    `).all(r.id);
    /* Les repondants se comptent en `submission` distincts, pas en lignes : une
       question multi-select produit plusieurs lignes pour une seule personne. */
    const respondents = db.prepare(`
      SELECT COUNT(DISTINCT submission) AS n FROM v_survey_answers WHERE question_id = ?
    `).get(r.id).n;

    const entry = {
      id: r.id, type: spec.type, label: spec.label, active: !!r.active,
      respondents, counts: {}, byLang: {}
    };
    for (const c of counts) entry.counts[c.answer] = c.n;
    for (const l of byLang) entry.byLang[l.lang] = l.n;

    if (spec.type === 'scale') {
      let sum = 0, n = 0;
      for (const c of counts) { sum += parseInt(c.answer, 10) * c.n; n += c.n; }
      entry.average = n ? Math.round(sum / n * 100) / 100 : null;
    } else {
      entry.options = spec.options;
    }
    results.push(entry);
  }
  res.json({ questions: results });
});

app.get('/v1/stats/live', adminLimiter, requireAdmin, (req, res) => res.json(liveStats()));

app.get('/v1/stats/today', adminLimiter, requireAdmin, (req, res) => {
  const startOfDay = new Date();
  startOfDay.setHours(0, 0, 0, 0);
  const n = db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_sessions WHERE start_ts >= ?`).get(startOfDay.getTime()).n;
  res.json({ today: n });
});

app.post('/v1/report', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  if (!GAME_TOKEN || gameToken !== GAME_TOKEN) return res.status(401).json({ error: 'unauthorized' });
  const b = req.body || {};
  db.prepare(`INSERT INTO bug_reports (player_id, error, stack, zone, version, platform, screenshot, ts) VALUES (?,?,?,?,?,?,?,?)`).run(
    isValidUUID(b.playerId) ? String(b.playerId) : null,
    String(b.error      || '').slice(0, 512),
    String(b.stack      || '').slice(0, 4096),
    String(b.zone       || '').slice(0, 32),
    String(b.version    || '').slice(0, 32),
    String(b.platform   || '').slice(0, 32),
    String(b.screenshot || '').slice(0, 200000),
    Date.now()
  );
  broadcastBugReport();
  res.json({ ok: true });
});

app.post('/v1/players/link', adminLimiter, requireAdmin, (req, res) => {
  const { uuid, discordUsername, discordId } = req.body || {};
  if (!uuid || !discordUsername) return res.status(400).json({ error: 'uuid and discordUsername required' });
  if (!isValidUUID(uuid)) return res.status(400).json({ error: 'invalid uuid format' });
  db.prepare(`INSERT OR REPLACE INTO discord_links (player_id, discord_username, discord_id, linked_at) VALUES (?, ?, ?, ?)`)
    .run(String(uuid).slice(0, 64), String(discordUsername).slice(0, 64), discordId ? String(discordId).slice(0, 32) : null, Date.now());
  res.json({ ok: true });
});

app.get('/v1/players/links', adminLimiter, requireAdmin, (req, res) => {
  const rows = db.prepare(`SELECT player_id, discord_id FROM discord_links WHERE discord_id IS NOT NULL`).all();
  res.json({ links: rows.map(r => ({ uuid: r.player_id, discordId: r.discord_id })) });
});

app.get('/v1/players/discord', gameLimiter, (req, res) => {
  const gameToken = req.get('X-Game-Token') || '';
  if (!GAME_TOKEN || gameToken !== GAME_TOKEN) return res.status(401).json({ error: 'unauthorized' });
  const uuid = String(req.query.uuid || '');
  if (!uuid) return res.status(400).json({ error: 'uuid required' });
  if (!isValidUUID(uuid)) return res.status(400).json({ error: 'invalid uuid format' });
  const row = db.prepare(`SELECT discord_username FROM discord_links WHERE player_id = ?`).get(uuid);
  res.json({ username: row ? row.discord_username : null });
});

app.get('/v1/players/zones', adminLimiter, requireAdmin, (req, res) => {
  const rows = db.prepare(`
    SELECT player_id, last_zone FROM v_sessions
    GROUP BY player_id HAVING last_seen = MAX(last_seen)
  `).all();
  const result = {};
  for (const row of rows) result[row.player_id] = row.last_zone || 'unknown';
  res.json(result);
});
app.get('/v1/reports', adminLimiter, requireAdmin, (req, res) => {
  const limit = Math.min(parseInt(req.query.limit || '100', 10), 500);
  const rows = db.prepare(`SELECT id, player_id, error, stack, zone, version, platform, screenshot, ts FROM v_bug_reports ORDER BY ts DESC LIMIT ?`).all(limit);
  res.json({ reports: rows });
});

app.delete('/v1/reports', adminLimiter, requireAdmin, (req, res) => {
  db.prepare(`DELETE FROM bug_reports`).run();
  res.json({ ok: true });
});

// suppression unitaire — la route globale ci-dessus efface tout, ce qui obligeait
// a repartir de zero pour se debarrasser d'un seul rapport deja traite
app.delete('/v1/reports/:id', adminLimiter, requireAdmin, (req, res) => {
  const id = parseInt(req.params.id, 10);
  if (!Number.isFinite(id)) return res.status(400).json({ error: 'invalid id' });
  const info = db.prepare(`DELETE FROM bug_reports WHERE id = ?`).run(id);
  if (info.changes === 0) return res.status(404).json({ error: 'not found' });
  res.json({ ok: true, deleted: id });
});

// ---------- Archive et remise a zero entre deux versions ----------

// Tables qui portent des mesures de jeu : elles repartent de zero a chaque
// version. Le reste (liens Discord, questions de sondage, annonces, manifeste
// de mise a jour, libelles de zones) est du contenu, pas de la mesure, et survit.
const STAT_TABLES = [
  'events',
  'sessions',
  'concurrent_snapshots',
  'deaths',
  'endings',
  'gameover_choices',
  'survey_answers',
  'bonuses',
  'link_clicks',
  'player_zones',
  'milestones',
  'captures'
];

// Archive complete des mesures, a prendre AVANT un reset : une fois les tables
// videes plus rien ne permet de les reconstituer.
app.get('/v1/admin/export', adminLimiter, requireAdmin, (req, res) => {
  const dump = { exportedAt: Date.now(), tables: {} };
  for (const t of STAT_TABLES) dump.tables[t] = db.prepare('SELECT * FROM ' + t).all();
  // les questions de sondage accompagnent leurs reponses, sinon l'archive est illisible
  dump.tables.survey_questions = db.prepare('SELECT * FROM survey_questions').all();
  const rec = getMeta.get('record_concurrent');
  dump.recordConcurrent = rec ? Number(rec.v) : 0;
  dump.counts = {};
  for (const t of Object.keys(dump.tables)) dump.counts[t] = dump.tables[t].length;

  const name = 'succubus-stats-' + new Date().toISOString().slice(0, 10) + '.json';
  res.setHeader('Content-Disposition', 'attachment; filename="' + name + '"');
  res.json(dump);
});

// Irreversible. Confirmation explicite exigee dans le corps pour qu'un appel
// accidentel ne vide pas la base.
app.post('/v1/admin/reset', adminLimiter, requireAdmin, (req, res) => {
  if (!req.body || req.body.confirm !== 'reset') {
    return res.status(400).json({ error: 'confirmation manquante', hint: 'POST {"confirm":"reset"}' });
  }

  const deleted = {};
  db.transaction(() => {
    for (const t of STAT_TABLES) deleted[t] = db.prepare('DELETE FROM ' + t).run().changes;
    // record_concurrent est une mesure, pas un reglage : il repart avec le reste.
    // Les autres cles de meta (manifeste de maj, libelles de zones) restent.
    // le record global et les 'record_concurrent:<version>' partent ensemble
    deleted.record_concurrent = db.prepare("DELETE FROM meta WHERE k = 'record_concurrent' OR k LIKE 'record_concurrent:%'").run().changes;
    // player_zones vient d'etre videe : le suivi de progression repart de maintenant
    setMeta.run('progression_since', String(Date.now()));
  })();

  // Sans VACUUM le fichier garde la taille des donnees effacees sur le volume.
  // Un echec ici ne remet pas en cause la suppression, deja committee.
  let vacuumed = true;
  try { db.exec('VACUUM'); } catch (e) { vacuumed = false; }

  res.json({ ok: true, deleted, vacuumed });
});

/* Efface les mesures d'UN joueur pour UNE version (sessions de test d'un build
   pas encore sorti, par exemple). La version est obligatoire : sans elle on
   effacerait aussi l'historique legitime du joueur. */
const PLAYER_VERSION_TABLES = ['deaths', 'endings', 'bonuses', 'player_zones', 'link_clicks', 'milestones', 'captures'];
app.delete('/v1/admin/player/:playerId', adminLimiter, requireAdmin, (req, res) => {
  const playerId = String(req.params.playerId || '').trim().slice(0, 64);
  const version = String(req.query.version || '').trim().slice(0, 32);
  if (!playerId || !version) return res.status(400).json({ error: 'playerId et ?version= obligatoires' });
  const deleted = {};
  db.transaction(() => {
    deleted.events = db.prepare('DELETE FROM events WHERE session_id IN (SELECT id FROM sessions WHERE player_id = ? AND version = ?)').run(playerId, version).changes;
    for (const t of PLAYER_VERSION_TABLES) deleted[t] = db.prepare('DELETE FROM ' + t + ' WHERE player_id = ? AND version = ?').run(playerId, version).changes;
    deleted.sessions = db.prepare('DELETE FROM sessions WHERE player_id = ? AND version = ?').run(playerId, version).changes;
    // plus aucune session dans cette version : son record de joueurs simultanes n'a plus de sens
    if (!db.prepare('SELECT 1 FROM sessions WHERE version = ? LIMIT 1').get(version)) {
      deleted.record_concurrent = db.prepare('DELETE FROM meta WHERE k = ?').run('record_concurrent:' + version).changes;
    }
  })();
  res.json({ ok: true, playerId, version, deleted });
});

/* Version affichee par le dashboard. Corps vide ou "all" pour tout revoir. */
app.get('/v1/admin/tracked-version', adminLimiter, requireAdmin, (req, res) => {
  res.json({ trackedVersion: trackedVersion() });
});

app.put('/v1/admin/tracked-version', adminLimiter, requireAdmin, (req, res) => {
  const v = String((req.body && req.body.version) || '').trim().slice(0, 32);
  if (!v || v === 'all') db.prepare("DELETE FROM meta WHERE k = 'tracked_version'").run();
  else setMeta.run('tracked_version', v);
  res.json({ ok: true, trackedVersion: trackedVersion() });
});

app.get('/v1/stats/dropoff', adminLimiter, requireAdmin, (req, res) => {
  /* rangeMs=all : drop-off depuis toujours, pour localiser les cartes ou les
     joueurs decrochent sans dependre de l'activite des dernieres 24 h. La vue
     v_sessions le restreint deja a la version suivie. */
  const range = req.query.rangeMs === 'all' ? Infinity
    : Math.max(1, Math.min(parseInt(req.query.rangeMs || (24 * 3600 * 1000), 10), 90 * 24 * 3600 * 1000));
  res.json(dropoffStats(range));
});
app.get('/v1/stats/concurrent', adminLimiter, requireAdmin, (req, res) => {
  const range  = Math.max(1, Math.min(parseInt(req.query.rangeMs  || (24 * 3600 * 1000), 10), 90 * 24 * 3600 * 1000));
  const bucket = Math.max(60000, Math.min(parseInt(req.query.bucketMs || (5 * 60 * 1000), 10), 24 * 3600 * 1000));
  res.json(concurrentHistory(range, bucket));
});

app.get('/v1/stats/newplayers', adminLimiter, requireAdmin, (req, res) => {
  // A "new player" on day D = a player whose FIRST session ever started on day D.
  const days = Math.max(1, Math.min(parseInt(req.query.days || '30', 10), 365));
  const since = Date.now() - days * 24 * 3600 * 1000;
  const rows = db.prepare(`
    WITH firsts AS (
      SELECT player_id, MIN(start_ts) AS first_ts
      FROM v_sessions
      GROUP BY player_id
    )
    SELECT strftime('%Y-%m-%d', first_ts / 1000, 'unixepoch', 'localtime') AS day,
           COUNT(*) AS count
    FROM firsts
    WHERE first_ts >= ?
    GROUP BY day
    ORDER BY day ASC
  `).all(since);
  res.json({ points: rows });
});

app.get('/v1/stats/platforms', adminLimiter, requireAdmin, (req, res) => {
  const totalRows = db.prepare(`
    SELECT platform, COUNT(DISTINCT player_id) AS players
    FROM v_sessions WHERE platform IS NOT NULL GROUP BY platform
  `).all();
  const total = {};
  for (const r of totalRows) total[r.platform] = r.players;

  const cutoff = Date.now() - ACTIVE_WINDOW_MS;
  const onlineRows = db.prepare(`
    SELECT platform, COUNT(*) AS online
    FROM v_sessions WHERE end_ts IS NULL AND last_seen >= ? AND platform IS NOT NULL GROUP BY platform
  `).all(cutoff);
  const online = {};
  for (const r of onlineRows) online[r.platform] = r.online;

  res.json({ total, online });
});

app.get('/v1/stats/languages', adminLimiter, requireAdmin, (req, res) => {
  /* Langue choisie dans les options du jeu. Deja un code a deux lettres,
     donc aucune normalisation a faire. Les sessions anterieures au retrait
     de `locale` ressortent en 'unknown' : leur langue de jeu n'a jamais
     ete connue, seule celle du systeme l'etait. */
  const rows = db.prepare(`
    SELECT CASE
             WHEN game_lang IS NULL OR game_lang = '' THEN 'unknown'
             ELSE LOWER(game_lang)
           END AS lang,
           COUNT(DISTINCT player_id) AS players
    FROM v_sessions
    GROUP BY lang
  `).all();
  const languages = {};
  for (const r of rows) languages[r.lang] = r.players;
  res.json({ languages });
});

// compare deux versions « 0.4.1 » facon numerique : 0.10 > 0.9, ce qu'un tri
// alphabetique se trompe a faire
function cmpVersion(a, b) {
  const pa = String(a).split(/[^\d]+/).filter(s => s !== '').map(Number);
  const pb = String(b).split(/[^\d]+/).filter(s => s !== '').map(Number);
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const d = (pa[i] || 0) - (pb[i] || 0);
    if (d !== 0) return d;
  }
  return 0;
}

app.get('/v1/stats/versions', adminLimiter, requireAdmin, (req, res) => {
  const totalRows = db.prepare(`
    SELECT version, COUNT(DISTINCT player_id) AS players
    FROM sessions WHERE version IS NOT NULL AND version != '' GROUP BY version
  `).all();
  const total = {};
  for (const r of totalRows) total[r.version] = r.players;

  const cutoff = Date.now() - ACTIVE_WINDOW_MS;
  const onlineRows = db.prepare(`
    SELECT version, COUNT(*) AS online
    FROM sessions WHERE end_ts IS NULL AND last_seen >= ? AND version IS NOT NULL AND version != '' GROUP BY version
  `).all(cutoff);
  const online = {};
  for (const r of onlineRows) online[r.version] = r.online;

  /* Version de reference : celle publiee dans le manifest d'update, qui est ce
     que le jeu propose reellement de telecharger. A defaut (aucun update publie),
     la plus haute version vue passer. */
  let latest = null;
  try {
    const row = getMeta.get('game_update_manifest');
    const m = row && row.v ? JSON.parse(row.v) : null;
    if (m && m.version) latest = String(m.version);
  } catch (e) {}
  const seen = Object.keys(total);
  if (!latest && seen.length) latest = seen.slice().sort(cmpVersion).pop();

  /* Les retardataires : derniere version connue de chaque joueur, quand elle est
     inferieure a la reference. C'est la liste a pinger vers itch quand une MAJ sort.
     Le pseudo Discord n'est present que pour les joueurs qui ont lie leur compte. */
  let laggards = [];
  if (latest) {
    const rows = db.prepare(`
      SELECT s.player_id, s.version, MAX(s.last_seen) AS last_seen, d.discord_username
      FROM sessions s
      LEFT JOIN discord_links d ON d.player_id = s.player_id
      WHERE s.version IS NOT NULL AND s.version != ''
      GROUP BY s.player_id
      ORDER BY last_seen DESC
      LIMIT 500
    `).all();
    laggards = rows.filter(r => cmpVersion(r.version, latest) < 0);
  }

  res.json({ total, online, latest, laggards });
});

app.get('/v1/stats/deaths', adminLimiter, requireAdmin, (req, res) => {
  const mapId = Number.isFinite(parseInt(req.query.mapId, 10)) ? parseInt(req.query.mapId, 10) : null;

  const byMap = db.prepare(`
    SELECT map_id, COUNT(*) AS count, COUNT(DISTINCT player_id) AS players
    FROM v_deaths WHERE map_id IS NOT NULL GROUP BY map_id ORDER BY count DESC
  `).all();

  /* Avec ?mapId= les classements ne portent que sur la carte affichee : dans
     une grotte de Naiades, savoir qu'Oneira domine le Jeu 1 n'apprend rien.
     byMap reste global, c'est lui qui alimente le selecteur de cartes. */
  const byEnemy = db.prepare(`
    SELECT enemy, COUNT(*) AS count, COUNT(DISTINCT player_id) AS players
    FROM v_deaths WHERE enemy IS NOT NULL AND enemy != '' AND (@map_id IS NULL OR map_id = @map_id)
    GROUP BY enemy ORDER BY count DESC
  `).all({ map_id: mapId });

  /* Classement de l'ennemi PRECIS, et non de sa famille : deux Nymphes du meme
     type n'ont pas du tout le meme taux de capture selon ou elles patrouillent.
     La cle est (map_id, enemy_event_id), le nom n'etant qu'une etiquette. Les
     captures anterieures a la colonne, ou sans coupable, restent hors classement.
     MAX(enemy_instance) : le nom est constant dans un groupe, l'agregat ne sert
     qu'a satisfaire le GROUP BY. */
  const byInstance = db.prepare(`
    SELECT map_id, enemy_event_id, MAX(enemy_instance) AS name, enemy AS family,
           COUNT(*) AS count, COUNT(DISTINCT player_id) AS players
    FROM v_deaths
    WHERE enemy_event_id IS NOT NULL AND (@map_id IS NULL OR map_id = @map_id)
    GROUP BY map_id, enemy_event_id
    ORDER BY count DESC
    LIMIT 40
  `).all({ map_id: mapId });

  /* Les croix de la carte. Agrege cote SQL : le dashboard recoit une position
     unique par case avec son poids, pas les dizaines de milliers de morts brutes.
     L'ennemi retenu est celui qui tue le plus souvent a cet endroit precis. */
  /* Une seule passe : comptes par (case, ennemi), puis le premier ennemi non
     nul de chaque case. L'ancienne version relancait une sous-requete sur toute
     la table pour CHAQUE case : cout en cases x captures, plusieurs secondes de
     serveur bloque des que la table grossit (et autant par bascule de version). */
  const points = db.prepare(`
    WITH cells AS (
      SELECT map_id, x, y, enemy, COUNT(*) AS c
      FROM v_deaths
      WHERE x IS NOT NULL AND y IS NOT NULL AND (@map_id IS NULL OR map_id = @map_id)
      GROUP BY map_id, x, y, enemy
    ), ranked AS (
      SELECT map_id, x, y, enemy,
             SUM(c) OVER (PARTITION BY map_id, x, y) AS total,
             ROW_NUMBER() OVER (PARTITION BY map_id, x, y ORDER BY (enemy IS NULL), c DESC, enemy) AS rn
      FROM cells
    )
    SELECT map_id, x, y, total AS count, enemy
    FROM ranked WHERE rn = 1
    ORDER BY count DESC
    LIMIT 5000
  `).all({ map_id: mapId });

  /* `total` compte les captures, `fatalTotal` les seules qui ont vide les PV.
     Le rapport entre les deux dit combien de fois un joueur se fait attraper
     avant d'y rester. */
  const totalRow = db.prepare(`
    SELECT COUNT(*) AS n,
           COUNT(DISTINCT player_id) AS players,
           SUM(CASE WHEN fatal = 1 THEN 1 ELSE 0 END) AS fatal
    FROM v_deaths
  `).get();

  /* Denominateur des pourcentages du classement : toutes les captures de la
     carte filtree (ou de tout le jeu sans filtre), coupable identifie ou non. */
  const scopeRow = mapId === null ? totalRow : db.prepare(`
    SELECT COUNT(*) AS n, COUNT(DISTINCT player_id) AS players FROM v_deaths WHERE map_id = ?
  `).get(mapId);

  res.json({
    byMap, byEnemy, byInstance, points,
    total: totalRow.n, players: totalRow.players, fatalTotal: totalRow.fatal || 0,
    mapId, scopeTotal: scopeRow.n, scopePlayers: scopeRow.players
  });
});

app.get('/v1/stats/endings', adminLimiter, requireAdmin, (req, res) => {
  /* On compte des JOUEURS, pas des lignes : « 50% fin Chad » parle de gens, et
     un meme joueur peut rejouer et revoir la meme fin dix fois. */
  const rows = db.prepare(`
    SELECT ending, COUNT(DISTINCT player_id) AS players FROM v_endings GROUP BY ending
  `).all();
  const endings = {};
  for (const r of rows) endings[r.ending] = r.players;

  const reached = db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_endings`).get().n;

  const favRows = db.prepare(`
    SELECT favourite, COUNT(*) AS n FROM v_endings
    WHERE favourite IS NOT NULL AND favourite != '' GROUP BY favourite ORDER BY n DESC
  `).all();
  const favourites = {};
  for (const r of favRows) favourites[r.favourite] = r.n;

  const choiceRows = db.prepare(`SELECT choice, COUNT(*) AS n FROM v_gameover_choices GROUP BY choice`).all();
  const afterDeath = {};
  for (const r of choiceRows) afterDeath[r.choice] = r.n;

  /* La reponse « Who was your favourite? » n'est reellement captee qu'a partir
     de la 0.5.1 (le hook des versions precedentes ne se declenchait jamais). */
  res.json({ endings, reached, favourites, afterDeath,
    favouriteSince: TRACKED_SINCE_051, favouriteNotTracked: trackedBefore(TRACKED_SINCE_051) });
});

/* Suivis apparus en 0.5.1 (bonus, clics sur les liens). Les joueurs des
   versions anterieures n'ont jamais pu les remonter : les compter au
   denominateur ecraserait les pourcentages en vue « toutes versions », et en
   vue 0.4.1 il n'y a tout simplement rien a mesurer. */
const TRACKED_SINCE_051 = '0.5.1';
const cmpVer = (a, b) => String(a).localeCompare(String(b), undefined, { numeric: true });

/* Clause « version IN (...) » limitee aux versions >= minVersion, pour la vue
   toutes versions. Avec une version suivie, les vues v_* filtrent deja : la
   clause est vide. Numerateur et denominateur passent par la meme, sans quoi un
   pourcentage pourrait depasser 100 %. */
function sinceClause(minVersion, col) {
  /* Une version precise : les vues ont deja tout filtre. Une edition (demo /
     full) regroupe plusieurs versions, dont certaines peuvent preceder le suivi :
     on applique donc la borne comme en vue toutes versions. */
  const tv = trackedVersion();
  if (tv && !EDITIONS.has(tv)) return { sql: '1=1', params: [] };
  const versions = db.prepare(`SELECT DISTINCT version FROM sessions WHERE version IS NOT NULL`).all()
    .map((r) => r.version).filter((v) => cmpVer(v, minVersion) >= 0);
  if (!versions.length) return { sql: '0=1', params: [] };
  return { sql: (col || 'version') + ' IN (' + versions.map(() => '?').join(',') + ')', params: versions };
}

function playersSince(minVersion) {
  const tv = trackedVersion();
  if (tv && !EDITIONS.has(tv) && cmpVer(tv, minVersion) < 0) return 0;
  const c = sinceClause(minVersion);
  return db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_sessions WHERE ` + c.sql).get(...c.params).n;
}

// la version suivie est-elle anterieure au suivi ? (null = toutes versions)
function trackedBefore(minVersion) {
  const tv = trackedVersion();
  if (tv === 'demo') return editionOf(minVersion) !== 'demo';   // la demo n'a jamais eu ce suivi
  if (tv === 'full') return false;
  return !!tv && cmpVer(tv, minVersion) < 0;
}

/* Bonus : part des joueurs de la version suivie qui ont trouve chacun d'eux.
   Le denominateur est le nombre de joueurs distincts de la version (sessions),
   pas ceux qui ont trouve au moins un bonus : c'est la visibilite du bonus
   aupres de TOUS les joueurs qu'on veut mesurer. */
app.get('/v1/stats/bonuses', adminLimiter, requireAdmin, (req, res) => {
  const c = sinceClause(TRACKED_SINCE_051);
  const rows = db.prepare(`
    SELECT bonus, COUNT(DISTINCT player_id) AS players, MAX(map_id) AS mapId
    FROM v_bonuses WHERE ` + c.sql + ` GROUP BY bonus ORDER BY bonus
  `).all(...c.params);
  const totalPlayers = playersSince(TRACKED_SINCE_051);
  const collectors = db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_bonuses WHERE ` + c.sql).get(...c.params).n;
  const perPlayer = db.prepare(`
    SELECT n AS found, COUNT(*) AS players FROM (
      SELECT player_id, COUNT(DISTINCT bonus) AS n FROM v_bonuses WHERE ` + c.sql + ` GROUP BY player_id
    ) GROUP BY n ORDER BY n
  `).all(...c.params);
  res.json({ totalPlayers, collectors, bonuses: rows, perPlayer,
    trackedSince: TRACKED_SINCE_051, notTracked: trackedBefore(TRACKED_SINCE_051) });
});

/* Clics sur les liens : cumul par cible et par provenance, et pour les dix
   dernieres annonces le rapport clics / affichages. */
app.get('/v1/stats/links', adminLimiter, requireAdmin, (req, res) => {
  const c = sinceClause(TRACKED_SINCE_051);
  const byTarget = db.prepare(`
    SELECT target, COUNT(*) AS clicks, COUNT(DISTINCT player_id) AS players
    FROM v_link_clicks WHERE ` + c.sql + ` GROUP BY target ORDER BY clicks DESC
  `).all(...c.params);
  const bySource = db.prepare(`
    SELECT source, target, COUNT(*) AS clicks
    FROM v_link_clicks WHERE ` + c.sql + ` GROUP BY source, target ORDER BY clicks DESC
  `).all(...c.params);
  /* view_count / click_count sont des compteurs bruts, sans version : une
     annonce est une, quelle que soit la version de qui la lit. */
  const announcements = db.prepare(`
    SELECT id, title, url, created_at AS createdAt, view_count AS views, click_count AS clicks, active
    FROM announcements ORDER BY created_at DESC LIMIT 10
  `).all();
  const totalPlayers = playersSince(TRACKED_SINCE_051);
  res.json({ byTarget, bySource, announcements, totalPlayers,
    trackedSince: TRACKED_SINCE_051, notTracked: trackedBefore(TRACKED_SINCE_051) });
});

app.get('/v1/stats/sessions', adminLimiter, requireAdmin, (req, res) => {
  // Average is based on FINISHED sessions only (a partial session isn't a "short session").
  const finished = db.prepare(`
    SELECT COUNT(*) AS total_sessions,
           AVG(end_ts - start_ts) AS avg_ms,
           SUM(end_ts - start_ts) AS total_ms,
           MAX(end_ts - start_ts) AS longest_ms
    FROM v_sessions WHERE end_ts IS NOT NULL AND end_ts > start_ts
  `).get();

  // Median duration of finished sessions (middle value; avg of two middles if even count).
  let medianMs = 0;
  const n = finished.total_sessions || 0;
  if (n > 0) {
    const off = Math.floor((n - 1) / 2);
    const lim = (n % 2 === 0) ? 2 : 1;
    const mids = db.prepare(`
      SELECT (end_ts - start_ts) AS d
      FROM v_sessions WHERE end_ts IS NOT NULL AND end_ts > start_ts
      ORDER BY d ASC LIMIT ? OFFSET ?
    `).all(lim, off);
    if (mids.length) medianMs = mids.reduce((a, r) => a + r.d, 0) / mids.length;
  }

  // Total cumulative time also counts time currently being played by ACTIVE sessions
  // (last_seen recent), so it climbs live. Crashed/ghost sessions are excluded.
  const now = Date.now();
  const cutoff = now - ACTIVE_WINDOW_MS;
  const active = db.prepare(`
    SELECT SUM(? - start_ts) AS ongoing_ms
    FROM v_sessions WHERE end_ts IS NULL AND last_seen >= ? AND start_ts <= ?
  `).get(now, cutoff, now);

  const totalMs = (finished.total_ms || 0) + (active.ongoing_ms || 0);
  res.json({
    total_sessions: finished.total_sessions || 0,
    avg_ms: Math.round(finished.avg_ms || 0),
    median_ms: Math.round(medianMs),
    longest_ms: Math.round(finished.longest_ms || 0),
    total_ms: Math.round(totalMs)
  });
});

// Demo completion: players who reached BOTH Trial 2 branches (the 2 crystals),
// plus per-map depth reached in each branch to locate where crystals are picked up.
app.get('/v1/stats/completion', adminLimiter, requireAdmin, (req, res) => {
  const bothBranches = db.prepare(`
    SELECT COUNT(*) AS n FROM (
      SELECT player_id FROM v_events WHERE zone='jeu2_gauche'
      INTERSECT
      SELECT player_id FROM v_events WHERE zone='jeu2_droite'
    )
  `).get().n;
  const gaucheOnly = db.prepare(`
    SELECT COUNT(*) AS n FROM (
      SELECT player_id FROM v_events WHERE zone='jeu2_gauche'
      EXCEPT
      SELECT player_id FROM v_events WHERE zone='jeu2_droite'
    )
  `).get().n;
  const droiteOnly = db.prepare(`
    SELECT COUNT(*) AS n FROM (
      SELECT player_id FROM v_events WHERE zone='jeu2_droite'
      EXCEPT
      SELECT player_id FROM v_events WHERE zone='jeu2_gauche'
    )
  `).get().n;
  const maps = db.prepare(`
    SELECT map_id, COUNT(DISTINCT player_id) AS players
    FROM v_events WHERE map_id IN (19,21,22,28,29,23,24,25,26,27,30,31,32,33,34)
    GROUP BY map_id ORDER BY map_id
  `).all();
  res.json({ bothBranches, gaucheOnly, droiteOnly, maps });
});

/* Debut du suivi de progression. Au premier demarrage avec player_zones, la
   table est amorcee avec les events encore presents (30 derniers jours) : ce
   sont des passages reels, rien n'est deduit. La date retenue est celle du plus
   vieil event, en deca on n'a plus l'historique complet de personne. */
if (!getMeta.get('progression_since')) {
  db.transaction(() => {
    const oldest = db.prepare(`SELECT MIN(ts) AS t FROM events`).get().t;
    db.prepare(`
      INSERT OR IGNORE INTO player_zones (player_id, zone, version, first_ts)
      SELECT e.player_id, e.zone, COALESCE(s.version, 'unknown'), MIN(e.ts)
      FROM events e LEFT JOIN sessions s ON s.id = e.session_id
      WHERE e.zone IS NOT NULL AND e.zone NOT IN ('', 'unknown')
      GROUP BY e.player_id, e.zone, COALESCE(s.version, 'unknown')
    `).run();
    setMeta.run('progression_since', String(oldest || Date.now()));
  })();
}

/* Progression : part des joueurs ayant atteint chaque zone au moins une fois.
   La base ne compte que les joueurs dont la toute premiere session est
   posterieure au debut du suivi : un ancien joueur qui revient directement en
   Trial 2 serait dans la base sans jamais apparaitre dans l'intro, et fausserait
   tous les pourcentages. */
app.get('/v1/stats/progression', adminLimiter, requireAdmin, (req, res) => {
  const since = Number(getMeta.get('progression_since').v);
  const NEW_PLAYERS = `(SELECT player_id FROM sessions GROUP BY player_id HAVING MIN(start_ts) >= ?)`;
  const rows = db.prepare(`
    SELECT zone, COUNT(DISTINCT player_id) AS players
    FROM v_player_zones WHERE player_id IN ${NEW_PLAYERS}
    GROUP BY zone
  `).all(since);
  const byZone = {};
  for (const r of rows) byZone[r.zone] = r.players;
  const base = db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_sessions WHERE player_id IN ${NEW_PLAYERS}`).get(since).n;
  res.json({ byZone, base, since });
});

/* Suivis apparus en 0.5.5 : paliers de l'histoire et captures par jeu termine. */
const TRACKED_SINCE_055 = '0.5.5';

/* Paliers : part des joueurs entres en jeu (au moins une zone atteinte) qui ont
   franchi chaque palier. Numerateur et denominateur sur les memes versions, sans
   quoi un pourcentage pourrait depasser 100 %. */
app.get('/v1/stats/milestones', adminLimiter, requireAdmin, (req, res) => {
  const c = sinceClause(TRACKED_SINCE_055);
  const rows = db.prepare(`
    SELECT milestone, COUNT(DISTINCT player_id) AS players
    FROM v_milestones WHERE ` + c.sql + ` GROUP BY milestone
  `).all(...c.params);
  const byMilestone = {};
  for (const r of rows) byMilestone[r.milestone] = r.players;
  const base = db.prepare(`SELECT COUNT(DISTINCT player_id) AS n FROM v_player_zones WHERE ` + c.sql).get(...c.params).n;
  res.json({ order: MILESTONES, byMilestone, base,
    trackedSince: TRACKED_SINCE_055, notTracked: trackedBefore(TRACKED_SINCE_055) });
});

/* Captures : nombre de fois ou le joueur s'est fait attraper pendant un jeu,
   releve au moment ou il le termine. Moyenne, mediane et repartition par jeu. */
const CAPTURE_BUCKETS = [[0, 0, '0'], [1, 2, '1-2'], [3, 5, '3-5'], [6, 10, '6-10'], [11, 20, '11-20'], [21, Infinity, '21+']];
app.get('/v1/stats/captures', adminLimiter, requireAdmin, (req, res) => {
  const c = sinceClause(TRACKED_SINCE_055);
  const all = db.prepare(`SELECT game, count FROM v_captures WHERE ` + c.sql + ` ORDER BY game, count`).all(...c.params);
  const byGame = {};
  for (const r of all) (byGame[r.game] = byGame[r.game] || []).push(r.count);
  const games = Object.keys(byGame).map(Number).sort((a, b) => a - b).map((g) => {
    const v = byGame[g], n = v.length;
    const median = n % 2 ? v[(n - 1) / 2] : (v[n / 2 - 1] + v[n / 2]) / 2;
    return {
      game: g, players: n,
      avg: Math.round(v.reduce((a, x) => a + x, 0) / n * 10) / 10,
      median, min: v[0], max: v[n - 1],
      buckets: CAPTURE_BUCKETS.map(([lo, hi, label]) => ({ label, players: v.filter((x) => x >= lo && x <= hi).length }))
    };
  });
  res.json({ games, trackedSince: TRACKED_SINCE_055, notTracked: trackedBefore(TRACKED_SINCE_055) });
});

// Diagnostic: distribution of finished-session durations across buckets.
app.get('/v1/stats/sessions/distribution', adminLimiter, requireAdmin, (req, res) => {
  const rows = db.prepare(`
    SELECT CASE
             WHEN d < 10000    THEN '00 <10s'
             WHEN d < 60000    THEN '01 10-60s'
             WHEN d < 300000   THEN '02 1-5m'
             WHEN d < 900000   THEN '03 5-15m'
             WHEN d < 1800000  THEN '04 15-30m'
             WHEN d < 3600000  THEN '05 30-60m'
             WHEN d < 7200000  THEN '06 1-2h'
             WHEN d < 21600000 THEN '07 2-6h'
             WHEN d < 43200000 THEN '08 6-12h'
             WHEN d < 86400000 THEN '09 12-24h'
             ELSE                   '10 >24h'
           END AS bucket,
           COUNT(*) AS n
    FROM (SELECT (end_ts - start_ts) AS d FROM v_sessions WHERE end_ts IS NOT NULL AND end_ts > start_ts)
    GROUP BY bucket
    ORDER BY bucket ASC
  `).all();
  const total = rows.reduce((a, r) => a + r.n, 0);
  res.json({ total, buckets: rows.map(r => ({ range: r.bucket.slice(3), n: r.n, pct: total ? Math.round(r.n / total * 1000) / 10 : 0 })) });
});

const DEFAULT_ZONE_LABELS = {
  intro: 'Intro / Maison', jeu1: 'Trial 1', jeu2_hub: 'Trial 2 — Hub',
  jeu2_gauche: 'Trial 2 — Left', jeu2_droite: 'Trial 2 — Right', jeu2_arbre: 'Trial 2 — Tree',
  endgame: 'Endgame', jeu3: 'Trial 3 — Desert', speciales: 'Special rooms', unknown: 'Unknown'
};

app.get('/v1/admin/zones', adminLimiter, requireAdmin, (req, res) => {
  const row = getMeta.get('zone_labels');
  try {
    const labels = row ? Object.assign({}, DEFAULT_ZONE_LABELS, JSON.parse(row.v)) : DEFAULT_ZONE_LABELS;
    res.json({ labels });
  } catch(e) {
    res.json({ labels: DEFAULT_ZONE_LABELS });
  }
});

app.put('/v1/admin/zones', adminLimiter, requireAdmin, (req, res) => {
  const labels = req.body || {};
  const cleaned = {};
  for (const k of Object.keys(DEFAULT_ZONE_LABELS)) {
    cleaned[k] = labels[k] !== undefined ? String(labels[k]).slice(0, 64) : DEFAULT_ZONE_LABELS[k];
  }
  setMeta.run('zone_labels', JSON.stringify(cleaned));
  res.json({ ok: true, labels: cleaned });
});

// ---------- Snapshot cron ----------
function takeSnapshot() {
  const cutoff = Date.now() - ACTIVE_WINDOW_MS;
  /* Releve global, toutes versions confondues : la courbe du dashboard ne s'en
     sert plus (elle se deduit des sessions), et l'estampiller avec la version
     affichee ferait dependre l'historique de ce que l'operateur regardait. */
  const n = db.prepare(`SELECT COUNT(*) AS n FROM sessions WHERE last_seen >= ? AND end_ts IS NULL`).get(cutoff).n;
  db.prepare(`INSERT OR REPLACE INTO concurrent_snapshots(ts, count) VALUES (?, ?)`).run(Date.now(), n);
  // retention 60 days
  db.prepare(`DELETE FROM concurrent_snapshots WHERE ts < ?`).run(Date.now() - 60 * 24 * 3600 * 1000);
}
setInterval(takeSnapshot, 60 * 1000);

// retention events 30 days
setInterval(() => {
  db.prepare(`DELETE FROM events WHERE ts < ?`).run(Date.now() - 30 * 24 * 3600 * 1000);
}, 3600 * 1000);

// ---------- HTTP + WS ----------
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/v1/stream' });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://x');
  const token = url.searchParams.get('token') || (req.headers['sec-websocket-protocol'] || '');
  if (!ADMIN_TOKEN || token !== ADMIN_TOKEN) {
    ws.close(4401, 'unauthorized');
    return;
  }
  ws.send(JSON.stringify({ type: 'snapshot', live: liveStats() }));
});

function broadcastBugReport() {
  const payload = JSON.stringify({ type: 'bug_report' });
  wss.clients.forEach((c) => { if (c.readyState === 1) c.send(payload); });
}

/* Previent le dashboard qu'une capture vient d'etre enregistree, pour qu'il
   redessine la carte sans attendre son cycle d'une minute. Le message ne porte
   aucune donnee : le client rappelle /v1/stats/deaths, seule source de verite.
   Groupe sur 300 ms, car un lot d'evenements peut en contenir plusieurs et
   plusieurs joueurs peuvent se faire prendre en meme temps. */
let captureTimer = null;
function broadcastCapture() {
  if (captureTimer) return;
  captureTimer = setTimeout(() => {
    captureTimer = null;
    const payload = JSON.stringify({ type: 'capture' });
    wss.clients.forEach((c) => { if (c.readyState === 1) c.send(payload); });
  }, 300);
}

let broadcastTimer = null;
function scheduleBroadcast() {
  if (broadcastTimer) return;
  broadcastTimer = setTimeout(() => {
    broadcastTimer = null;
    const payload = JSON.stringify({ type: 'snapshot', live: liveStats() });
    wss.clients.forEach((c) => { if (c.readyState === 1) c.send(payload); });
  }, 500);
}

setInterval(() => scheduleBroadcast(), 5000); // keep clients fresh even without events

server.listen(PORT, () => {
  console.log(`[boot] telemetry server listening on :${PORT}`);
});
