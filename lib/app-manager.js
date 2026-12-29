'use strict';

const { EventEmitter } = require('events');
const fs = require('fs');
const path = require('path');
const { GitHubClient, normalizeRepoEntry, hasUpdateAvailable, parseRepoInput } = require('./github');
const { SshClient, extractLanHost, isLoopbackHost } = require('./ssh-client');
const { DockerClient } = require('./docker-client');
const { i18n } = require('./i18n');

const MAX_LOG_ENTRIES = 500;
const MAX_APP_LOG_ENTRIES = 600;

/**
 * Classify the installation origin of an app on Homey for clear UI labels.
 *
 * @param {{ origin?: string, channel?: string } | null | undefined} homeyApp
 * @param {boolean} managedByAppFetch
 * @returns {'appfetch'|'cli'|'appstore'|'appstore_test'}
 */
function classifyHomeyOrigin(homeyApp, managedByAppFetch) {
  if (homeyApp && homeyApp.origin === 'appstore') {
    return homeyApp.channel === 'test' ? 'appstore_test' : 'appstore';
  }
  if (managedByAppFetch) {
    return 'appfetch';
  }
  if (homeyApp && (homeyApp.origin === 'devkit_install' || homeyApp.origin === 'devkit_run')) {
    return 'cli';
  }
  return managedByAppFetch ? 'appfetch' : 'appstore';
}

let APP_MANIFEST_META = { id: 'com.appfetch.rtm', version: '1.0.1' };
try {
  const m = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'app.json'), 'utf8'));
  APP_MANIFEST_META = { id: m.id || 'com.appfetch.rtm', version: m.version || '1.0.1' };
} catch (_) {
  // fallback
}

/**
 * Format timestamp for Homey capability `last_check` (e.g. "17-12 11:30").
 *
 * @param {Date} [date]
 * @returns {string}
 */
function formatLastCheck(date = new Date()) {
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(date.getDate())}-${pad(date.getMonth() + 1)} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

/**
 * Compute the next randomized run timestamp inside a daily hour window [startHour, endHour).
 * Defaults to a random moment between 02:00 and 06:00 local time.
 * Always returns a date at least `minDelayMs` in the future.
 *
 * @param {Date} [now]
 * @param {number} [startHour]
 * @param {number} [endHour]
 * @param {() => number} [randomFn]
 * @param {number} [minDelayMs]
 * @returns {{ nextRun: Date, delayMs: number }}
 */
function computeNextWindowRun(
  now = new Date(),
  startHour = 2,
  endHour = 6,
  randomFn = Math.random,
  minDelayMs = 60 * 1000,
) {
  const start = Math.max(0, Math.min(23, Math.floor(Number.isFinite(Number(startHour)) ? Number(startHour) : 2)));
  const end = Math.max(0, Math.min(23, Math.floor(Number.isFinite(Number(endHour)) ? Number(endHour) : 6)));

  let windowHours = end - start;
  if (windowHours <= 0) {
    windowHours += 24;
  }
  const windowMs = windowHours * 60 * 60 * 1000;
  const rand = Math.max(0, Math.min(0.999999, Number(randomFn())));
  const offsetMs = Math.floor(rand * windowMs);

  const candidate = new Date(now.getTime());
  candidate.setHours(start, 0, 0, 0);
  candidate.setTime(candidate.getTime() + offsetMs);

  // If the chosen time for today has already passed (or is too soon), schedule for tomorrow
  if (candidate.getTime() <= now.getTime() + minDelayMs) {
    const tomorrow = new Date(now.getTime());
    tomorrow.setDate(tomorrow.getDate() + 1);
    tomorrow.setHours(start, 0, 0, 0);
    tomorrow.setTime(tomorrow.getTime() + offsetMs);
    return {
      nextRun: tomorrow,
      delayMs: Math.max(minDelayMs, tomorrow.getTime() - now.getTime()),
    };
  }

  return {
    nextRun: candidate,
    delayMs: candidate.getTime() - now.getTime(),
  };
}

class AppManager extends EventEmitter {
  /**
   * @param {{
   *   storage: { get: (k: string) => Promise<any>, set: (k: string, v: any) => Promise<void> },
   *   getSettings: () => Record<string, any>,
   *   getLanguage?: () => string,
   *   getLocalAddress?: () => Promise<string>,
   *   onCapabilities?: (caps: Record<string, any>) => Promise<void>,
   *   onTrigger?: (triggerId: string, tokens: Record<string, any>) => Promise<void>,
   *   githubClient?: GitHubClient,
   *   sshClient?: SshClient,
   *   dockerClient?: DockerClient,
   *   logger?: { log: Function, error: Function }
   * }} options
   */
  constructor(options) {
    super();
    this.storage = options.storage;
    this.getSettings = options.getSettings;
    this.getLanguage = options.getLanguage || (() => 'en');
    this.getLocalAddress = options.getLocalAddress || (async () => '');
    this.onCapabilities = options.onCapabilities || (async () => {});
    this.onTrigger = options.onTrigger || (async () => {});
    this.logger = options.logger || console;

    this.github = options.githubClient || new GitHubClient();
    this.ssh = options.sshClient || new SshClient();
    this.docker = options.dockerClient || new DockerClient();

    this.defaultApps = [];
    this.customApps = [];
    this.installedApps = {};
    this.homeyApps = {};
    this.remoteStatus = {};
    this.knownRepoIds = [];
    this.notifiedUpdates = {};
    this.lastUpdatesCount = 0;
    this.lastCheck = '';
    this.backendOnline = false;
    this.backendInfo = null;
    this.lastBackendError = '';
    this.initialized = false;

    this.installingAppId = null;
    this.activeDebugRun = null;
    this.logs = [];
    this.nextLogId = 1;
    this.appLogs = new Map();
    this.nextAppLogId = 1;
  }

  t(key, params = {}) {
    return i18n.t(key, params, this.getLanguage());
  }

  /**
   * Append a log line to the ring buffer and broadcast it to live SSE listeners.
   *
   * @param {string} message
   * @param {'info'|'warn'|'error'|'success'} [level]
   */
  addLog(message, level = 'info') {
    const entry = {
      id: this.nextLogId++,
      timestamp: new Date().toISOString(),
      level,
      message: String(message),
    };
    this.logs.push(entry);
    if (this.logs.length > MAX_LOG_ENTRIES) {
      this.logs.splice(0, this.logs.length - MAX_LOG_ENTRIES);
    }
    this.emit('log', entry);
    return entry;
  }

  clearLogs() {
    this.logs = [];
    this.emit('logs_cleared');
  }

  getLogs(sinceId = 0) {
    if (!sinceId) return [...this.logs];
    return this.logs.filter((entry) => entry.id > sinceId);
  }

  /**
   * Append a per-app log line (install/update logs or live `homey app run` stdout/stderr)
   * and emit `app_log` for Dozzle-style SSE subscribers.
   *
   * @param {string} appId
   * @param {string} message
   * @param {'stdout'|'stderr'|'info'|'warn'|'error'|'success'|'system'} [stream]
   */
  addAppLog(appId, message, stream = 'stdout') {
    if (!appId) return null;
    const key = String(appId);
    if (!this.appLogs.has(key)) {
      this.appLogs.set(key, []);
    }
    const list = this.appLogs.get(key);
    const entry = {
      id: this.nextAppLogId++,
      timestamp: new Date().toISOString(),
      stream,
      message: String(message),
    };
    list.push(entry);
    if (list.length > MAX_APP_LOG_ENTRIES) {
      list.splice(0, list.length - MAX_APP_LOG_ENTRIES);
    }
    this.emit('app_log', { appId: key, entry });
    return entry;
  }

  getAppLogs(appId, sinceId = 0) {
    const list = this.appLogs.get(String(appId || '')) || [];
    if (!sinceId) return [...list];
    return list.filter((e) => e.id > sinceId);
  }

  clearAppLogs(appId) {
    const key = String(appId || '');
    this.appLogs.set(key, []);
    this.emit('app_logs_cleared', { appId: key });
  }

  /**
   * Load persisted state from Homey device store and configure backend clients.
   */
  async init() {
    this.defaultApps = (await this.storage.get('defaultApps')) || [];
    this.customApps = (await this.storage.get('customApps')) || [];
    this.installedApps = (await this.storage.get('installedApps')) || {};
    this.homeyApps = (await this.storage.get('homeyApps')) || {};
    this.remoteStatus = (await this.storage.get('remoteStatus')) || {};
    this.knownRepoIds = (await this.storage.get('knownRepoIds')) || this.getAllRepos().map((r) => r.id);
    this.notifiedUpdates = (await this.storage.get('notifiedUpdates')) || {};
    this.lastUpdatesCount = Number((await this.storage.get('lastUpdatesCount')) || 0);
    this.lastCheck = (await this.storage.get('lastCheck')) || '';

    await this.syncClientConfig();

    // Finalize any pending self-update that restarted this app while `homey app install` completed
    const pendingSelf = await this.storage.get('pendingSelfUpdate');
    if (pendingSelf && pendingSelf.id === APP_MANIFEST_META.id) {
      const prevInstalled = this.installedApps[APP_MANIFEST_META.id] || {};
      this.installedApps[APP_MANIFEST_META.id] = {
        ...prevInstalled,
        id: APP_MANIFEST_META.id,
        name: pendingSelf.name || prevInstalled.name || 'AppFetch',
        repo: pendingSelf.repo || prevInstalled.repo || 'Radiotechniman/com.appfetch.rtm',
        ref: pendingSelf.ref || prevInstalled.ref || 'main',
        subpath: pendingSelf.subpath || '',
        version: APP_MANIFEST_META.version,
        commitSha: pendingSelf.commitSha || prevInstalled.commitSha || '',
        installedAt: new Date().toISOString(),
      };
      delete this.notifiedUpdates[APP_MANIFEST_META.id];
      await this.storage.set('installedApps', this.installedApps);
      await this.storage.set('notifiedUpdates', this.notifiedUpdates);
      await this.storage.set('pendingSelfUpdate', null);
      await this.syncBackupToBackend();
      this.addLog(
        this.t('logs.selfUpdateCompleted', { version: APP_MANIFEST_META.version }),
        'success',
      );
      await this.onTrigger('install_succeeded', {
        app_name: this.installedApps[APP_MANIFEST_META.id].name,
        version: APP_MANIFEST_META.version,
      });
    }

    this.initialized = true;
    await this.pushCapabilities();
  }

  /**
   * Apply current device settings and stored SSH private key to backend clients.
   */
  async syncClientConfig() {
    const settings = this.getSettings() || {};
    this.github.setToken(settings.github_token || '');

    let sshHost = extractLanHost(settings.ssh_host || '');
    if (!sshHost && settings.backend_mode !== 'docker') {
      try {
        const localAddr = await this.getLocalAddress();
        sshHost = extractLanHost(localAddr);
      } catch (_) {
        // leave empty if unavailable
      }
    }

    const privateKey = (await this.storage.get('sshPrivateKey')) || '';
    this.ssh.updateConfig({
      host: sshHost,
      port: Number(settings.ssh_port) || 22,
      username: settings.ssh_username || 'homey',
      privateKey,
    });

    this.docker.updateConfig({
      url: settings.docker_url || '',
      token: settings.docker_token || '',
    });
  }

  getBackendMode() {
    const settings = this.getSettings() || {};
    return settings.backend_mode === 'docker' ? 'docker' : 'ssh';
  }

  /**
   * Return deduplicated list of all known repos (default + custom, custom takes precedence on ID collision).
   */
  getAllRepos() {
    const map = new Map();
    for (const item of this.defaultApps) {
      map.set(item.id, { ...item, source: 'default' });
    }
    for (const item of this.customApps) {
      map.set(item.id, { ...item, source: 'custom' });
    }
    return Array.from(map.values());
  }

  /**
   * Find a repository entry by ID or `owner/repo`.
   *
   * @param {string} idOrRepo
   */
  findRepo(idOrRepo) {
    if (!idOrRepo) return null;
    const needle = String(idOrRepo).trim().toLowerCase();
    return this.getAllRepos().find(
      (r) => r.id.toLowerCase() === needle || r.repo.toLowerCase() === needle,
    ) || null;
  }

  /**
   * Build enriched view of all repos + installed status + update status.
   */
  getAppsSnapshot() {
    const repos = this.getAllRepos();
    const knownIds = new Set(repos.map((r) => r.id));
    const reposByAppId = new Map();
    for (const r of repos) {
      reposByAppId.set(r.id, r);
      const baseId = r.id.split('@')[0];
      if (!reposByAppId.has(baseId)) reposByAppId.set(baseId, r);
    }

    const enriched = repos.map((repo) => {
      const installed = this.installedApps[repo.id] || null;
      const baseId = repo.id.split('@')[0];
      const liveHomey = this.homeyApps[repo.id] || this.homeyApps[baseId] || null;
      const remote = this.remoteStatus[repo.id] || null;
      const updateAvailable = hasUpdateAvailable(installed, remote);
      const homeyOriginType = liveHomey ? classifyHomeyOrigin(liveHomey, Boolean(installed)) : null;

      return {
        ...repo,
        installed: Boolean(installed),
        installedOnHomey: Boolean(liveHomey),
        homeyOrigin: liveHomey ? liveHomey.origin : null,
        homeyOriginType,
        homeyChannel: liveHomey ? liveHomey.channel : null,
        homeyVersion: liveHomey ? liveHomey.version : null,
        homeyState: liveHomey ? liveHomey.state : null,
        homeyCrashedMessage: liveHomey ? liveHomey.crashedMessage : '',
        installedVersion: installed ? installed.version : null,
        installedCommitSha: installed ? installed.commitSha : null,
        installedAt: installed ? installed.installedAt : null,
        latestVersion: remote ? remote.latestVersion : null,
        latestRef: remote ? remote.latestRef : (repo.ref || null),
        sourceType: remote ? remote.sourceType : (repo.ref ? 'branch' : null),
        latestCommitSha: remote ? remote.commitSha : null,
        releaseUrl: (remote && remote.releaseUrl)
          || (repo.ref ? `https://github.com/${repo.repo}/tree/${encodeURIComponent(repo.ref)}` : `https://github.com/${repo.repo}`),
        checkedAt: remote ? remote.checkedAt : null,
        updateAvailable,
        canLiveDebug: repo.id.toLowerCase() !== APP_MANIFEST_META.id.toLowerCase(),
        debugActive: Boolean(this.activeDebugRun && this.activeDebugRun.appId === repo.id),
      };
    });

    // Include any installed apps that were later removed from lists
    for (const [appId, installed] of Object.entries(this.installedApps)) {
      if (!knownIds.has(appId)) {
        const remote = this.remoteStatus[appId] || null;
        const liveHomey = this.homeyApps[appId] || null;
        enriched.push({
          id: appId,
          name: installed.name || appId,
          repo: installed.repo || '',
          ref: installed.ref || '',
          subpath: installed.subpath || '',
          runNpmInstall: true,
          description: '',
          source: 'installed',
          installed: true,
          installedOnHomey: Boolean(liveHomey),
          homeyOrigin: liveHomey ? liveHomey.origin : null,
          homeyOriginType: classifyHomeyOrigin(liveHomey, true),
          homeyChannel: liveHomey ? liveHomey.channel : null,
          homeyVersion: liveHomey ? liveHomey.version : null,
          homeyState: liveHomey ? liveHomey.state : null,
          homeyCrashedMessage: liveHomey ? liveHomey.crashedMessage : '',
          installedVersion: installed.version || 'unknown',
          installedCommitSha: installed.commitSha || null,
          installedAt: installed.installedAt || null,
          latestVersion: remote ? remote.latestVersion : null,
          latestRef: remote ? remote.latestRef : null,
          latestCommitSha: remote ? remote.commitSha : null,
          releaseUrl: (remote && remote.releaseUrl) || (installed.repo ? `https://github.com/${installed.repo}` : ''),
          checkedAt: remote ? remote.checkedAt : null,
          updateAvailable: hasUpdateAvailable(installed, remote),
          canLiveDebug: Boolean(installed.repo) && appId.toLowerCase() !== APP_MANIFEST_META.id.toLowerCase(),
          debugActive: Boolean(this.activeDebugRun && this.activeDebugRun.appId === appId),
        });
      }
    }

    // Build unified list of ALL installed apps on Homey (combining live Homey apps + AppFetch-tracked apps)
    const homeyInstalledMap = new Map();
    for (const app of enriched.filter((a) => a.installed)) {
      const liveHomey = this.homeyApps[app.id] || this.homeyApps[app.id.split('@')[0]] || null;
      homeyInstalledMap.set(app.id, {
        ...app,
        originType: classifyHomeyOrigin(liveHomey, true),
        origin: liveHomey ? liveHomey.origin : 'devkit_install',
        channel: liveHomey ? liveHomey.channel : 'live',
        state: liveHomey ? liveHomey.state : 'running',
        enabled: liveHomey ? liveHomey.enabled : true,
        crashedMessage: liveHomey ? liveHomey.crashedMessage : '',
        author: liveHomey ? liveHomey.author : '',
        managedByAppFetch: true,
        hasRepo: Boolean(app.repo),
        canLiveDebug: Boolean(app.repo) && app.id.toLowerCase() !== APP_MANIFEST_META.id.toLowerCase(),
        debugActive: Boolean(this.activeDebugRun && this.activeDebugRun.appId === app.id),
      });
    }

    for (const live of Object.values(this.homeyApps || {})) {
      if (!live || !live.id) continue;
      // Skip if already present via an AppFetch-installed entry (including branch-qualified IDs)
      const existing = homeyInstalledMap.get(live.id)
        || Array.from(homeyInstalledMap.values()).find((x) => x.id.split('@')[0] === live.id);
      if (existing) continue;

      const repoMatch = reposByAppId.get(live.id) || null;
      const originType = classifyHomeyOrigin(live, false);
      const remote = repoMatch ? this.remoteStatus[repoMatch.id] : null;
      const isSelf = live.id.toLowerCase() === APP_MANIFEST_META.id.toLowerCase();

      homeyInstalledMap.set(live.id, {
        id: live.id,
        name: live.name || (repoMatch && repoMatch.name) || live.id,
        repo: repoMatch ? repoMatch.repo : '',
        ref: repoMatch ? (repoMatch.ref || '') : '',
        subpath: repoMatch ? (repoMatch.subpath || '') : '',
        description: repoMatch ? (repoMatch.description || '') : '',
        source: repoMatch ? repoMatch.source : 'homey',
        installed: true,
        installedOnHomey: true,
        installedVersion: live.version || 'unknown',
        latestVersion: remote ? remote.latestVersion : null,
        latestRef: remote ? remote.latestRef : (repoMatch ? repoMatch.ref : null),
        sourceType: remote ? remote.sourceType : null,
        releaseUrl: (remote && remote.releaseUrl) || (repoMatch ? `https://github.com/${repoMatch.repo}` : ''),
        updateAvailable: repoMatch && originType !== 'appstore' && originType !== 'appstore_test'
          ? hasUpdateAvailable({ version: live.version }, remote)
          : false,
        originType,
        origin: live.origin || 'appstore',
        channel: live.channel || 'live',
        state: live.state || 'running',
        enabled: live.enabled !== false,
        crashedMessage: live.crashedMessage || '',
        author: live.author || '',
        managedByAppFetch: false,
        hasRepo: Boolean(repoMatch && repoMatch.repo),
        canLiveDebug: Boolean(repoMatch && repoMatch.repo) && !isSelf,
        debugActive: Boolean(this.activeDebugRun && this.activeDebugRun.appId === live.id),
      });
    }

    const homeyInstalledApps = Array.from(homeyInstalledMap.values()).sort((a, b) => {
      // Show AppFetch & CLI apps first, then App Store apps, alphabetically within each group
      const rank = (x) => (x.originType === 'appfetch' ? 0 : (x.originType === 'cli' ? 1 : 2));
      const diff = rank(a) - rank(b);
      return diff !== 0 ? diff : String(a.name || a.id).localeCompare(String(b.name || b.id));
    });

    const installedList = enriched.filter((a) => a.installed);
    const updatesList = installedList.filter((a) => a.updateAvailable);

    return {
      appVersion: APP_MANIFEST_META.version,
      appId: APP_MANIFEST_META.id,
      backend: {
        mode: this.getBackendMode(),
        online: this.backendOnline,
        error: this.lastBackendError || null,
        info: this.backendInfo,
      },
      stats: {
        updatesAvailable: updatesList.length,
        installedCount: installedList.length,
        homeyInstalledCount: homeyInstalledApps.length,
        reposCount: repos.length,
        defaultCount: this.defaultApps.length,
        customCount: this.customApps.length,
        hasUpdates: updatesList.length > 0,
        lastCheck: this.lastCheck || '',
      },
      busy: Boolean(this.installingAppId),
      installingAppId: this.installingAppId,
      activeDebugAppId: this.activeDebugRun ? this.activeDebugRun.appId : null,
      apps: enriched,
      installedApps: installedList,
      homeyInstalledApps,
      defaultApps: enriched.filter((a) => a.source === 'default'),
      customApps: enriched.filter((a) => a.source === 'custom'),
    };
  }

  /**
   * Push all 6 driver capabilities to Homey.
   */
  async pushCapabilities() {
    const snap = this.getAppsSnapshot();
    await this.onCapabilities({
      updates_available: snap.stats.updatesAvailable,
      installed_apps_count: snap.stats.installedCount,
      repos_count: snap.stats.reposCount,
      has_updates: snap.stats.hasUpdates,
      last_check: snap.stats.lastCheck || this.t('common.never'),
      backend_online: this.backendOnline,
    });
  }

  /**
   * Compare current repo list against previously stored `knownRepoIds` and trigger
   * `repos_count_changed` whenever the set or count changes.
   */
  async reconcileRepoCount() {
    const currentRepos = this.getAllRepos();
    const currentIds = currentRepos.map((r) => r.id);
    const prevIds = Array.isArray(this.knownRepoIds) ? this.knownRepoIds : [];

    const prevSet = new Set(prevIds);
    const currSet = new Set(currentIds);

    const added = currentIds.filter((id) => !prevSet.has(id));
    const removed = prevIds.filter((id) => !currSet.has(id));

    const oldCount = prevIds.length;
    const newCount = currentIds.length;

    if (added.length > 0 || removed.length > 0 || newCount !== oldCount) {
      this.knownRepoIds = currentIds;
      await this.storage.set('knownRepoIds', currentIds);

      if (newCount !== oldCount) {
        await this.onTrigger('repos_count_changed', {
          new_count: newCount,
          old_count: oldCount,
          diff: newCount - oldCount,
          default_count: this.defaultApps.length,
          custom_count: this.customApps.length,
          added_repos: added.join(', '),
          removed_repos: removed.join(', '),
        });
      }
    }
  }

  /**
   * Check backend reachability (SSH or external Docker server), update `backend_online`,
   * and trigger `backend_offline` when unreachable.
   */
  async checkBackendHealth() {
    await this.syncClientConfig();
    const mode = this.getBackendMode();
    const wasOnline = this.backendOnline;

    try {
      if (mode === 'docker') {
        const info = await this.docker.verifyEnvironment();
        this.backendOnline = Boolean(info.online);
        this.backendInfo = info;
        this.lastBackendError = '';

        // In Docker mode, also poll container status for installed apps
        try {
          const status = await this.docker.getStatus();
          if (status && status.installedApps && typeof status.installedApps === 'object') {
            this.installedApps = { ...this.installedApps, ...status.installedApps };
            await this.storage.set('installedApps', this.installedApps);
          }
        } catch (_) {
          // Optional endpoint; health already succeeded
        }
      } else {
        if (isLoopbackHost(this.ssh.host)) {
          throw new Error(this.t('errors.loopbackNotAllowed'));
        }
        const info = await this.ssh.verifyEnvironment();
        this.backendOnline = Boolean(info.online);
        this.backendInfo = info;
        this.lastBackendError = info.loggedIn ? '' : this.t('errors.homeyNotLoggedIn');

        if (info.loggedIn && typeof this.ssh.listInstalledHomeyApps === 'function') {
          try {
            const live = await this.ssh.listInstalledHomeyApps();
            if (live) {
              this.homeyApps = live;
              await this.storage.set('homeyApps', this.homeyApps);
            }
          } catch (_) {
            // Non-fatal
          }
        }
      }

      if (!wasOnline && this.backendOnline) {
        this.addLog(this.t('logs.backendOnline', { mode }), 'success');
      }
    } catch (err) {
      const errorMsg = err.message || String(err);
      this.backendOnline = false;
      this.lastBackendError = errorMsg;
      this.addLog(this.t('logs.backendOffline', { mode, error: errorMsg }), 'error');

      if (wasOnline || !this.initialized) {
        await this.onTrigger('backend_offline', {
          mode,
          error: errorMsg,
        });
      }
    }

    await this.pushCapabilities();
    return {
      online: this.backendOnline,
      mode,
      info: this.backendInfo,
      error: this.lastBackendError,
    };
  }

  /**
   * Refresh `default_apps.json` from the configured GitHub raw URL without touching `custom_apps.json`.
   */
  async refreshDefaultList() {
    await this.syncClientConfig();
    const settings = this.getSettings() || {};
    const url = (settings.default_apps_url || '').trim();
    if (!url) {
      return this.defaultApps;
    }

    this.addLog(this.t('logs.refreshingDefaultList', { url }), 'info');
    const fetched = await this.github.fetchDefaultAppsList(url);
    this.defaultApps = fetched;
    await this.storage.set('defaultApps', this.defaultApps);

    await this.reconcileRepoCount();
    await this.pushCapabilities();
    this.addLog(this.t('logs.defaultListRefreshed', { count: fetched.length }), 'success');
    return this.defaultApps;
  }

  /**
   * Check GitHub for updates across all known repositories — or a specific list (`default`, `custom`, `both`).
   *
   * @param {{ refreshDefaultList?: boolean, scope?: 'both'|'default'|'custom' }} [options]
   */
  async checkForUpdates(options = {}) {
    await this.syncClientConfig();
    const scope = options.scope === 'default' || options.scope === 'custom' ? options.scope : 'both';

    if (options.refreshDefaultList && scope !== 'custom') {
      try {
        await this.refreshDefaultList();
      } catch (err) {
        this.addLog(`Default list refresh failed: ${err.message}`, 'warn');
      }
    }

    await this.checkBackendHealth();

    this.addLog(this.t('logs.startingCheck'), 'info');
    const allRepos = this.getAllRepos();
    const repos = scope === 'both'
      ? allRepos
      : allRepos.filter((r) => r.source === scope);

    for (const entry of repos) {
      try {
        const latest = await this.github.checkRepoLatest(entry);
        this.remoteStatus[entry.id] = latest;

        // Fire `update_available` trigger if this app is installed and a newer version appeared
        const installed = this.installedApps[entry.id];
        if (installed && hasUpdateAvailable(installed, latest)) {
          const alreadyNotified = this.notifiedUpdates[entry.id];
          const fingerprint = `${latest.latestVersion}@${(latest.commitSha || '').slice(0, 7)}`;
          if (alreadyNotified !== fingerprint) {
            this.notifiedUpdates[entry.id] = fingerprint;
            await this.onTrigger('update_available', {
              app_name: entry.name,
              app_id: entry.id,
              current_version: installed.version || 'unknown',
              latest_version: latest.latestVersion || 'unknown',
            });
          }
        }
      } catch (err) {
        this.addLog(`GitHub check failed for ${entry.repo}: ${err.message}`, 'warn');
      }
    }

    this.lastCheck = formatLastCheck(new Date());
    await this.storage.set('remoteStatus', this.remoteStatus);
    await this.storage.set('notifiedUpdates', this.notifiedUpdates);
    await this.storage.set('lastCheck', this.lastCheck);

    const snap = this.getAppsSnapshot();
    const newUpdatesCount = snap.stats.updatesAvailable;
    if (newUpdatesCount !== this.lastUpdatesCount) {
      this.lastUpdatesCount = newUpdatesCount;
      await this.storage.set('lastUpdatesCount', newUpdatesCount);
      await this.onTrigger('updates_available_changed', {
        updates_available: newUpdatesCount,
      });
    }

    await this.pushCapabilities();
    this.addLog(
      this.t('logs.checkCompleted', {
        updates: snap.stats.updatesAvailable,
        installed: snap.stats.installedCount,
        repos: snap.stats.reposCount,
      }),
      'success',
    );

    return snap;
  }

  /**
   * Add a custom GitHub repository to `custom_apps.json` (never overwritten by default list updates).
   *
   * @param {{ repo: string, id?: string, name?: string, ref?: string, subpath?: string, runNpmInstall?: boolean, description?: string }} input
   */
  async addCustomRepo(input) {
    await this.syncClientConfig();

    let parsed;
    try {
      parsed = parseRepoInput(input.repo);
    } catch (_) {
      throw new Error(this.t('errors.invalidRepo'));
    }

    const entry = normalizeRepoEntry(
      {
        ...input,
        repo: parsed.fullName,
        ref: (input.ref && String(input.ref).trim()) || parsed.inferredRef || '',
      },
      'custom',
    );

    // Fetch latest version/commit from GitHub immediately (and enrich missing id/name from app.json)
    let latest = null;
    try {
      latest = await this.github.checkRepoLatest(entry);
      if (!input.id && latest.manifestId) entry.id = latest.manifestId;
      if (!input.name && latest.manifestName) entry.name = latest.manifestName;
    } catch (_) {
      // Fallback to normalized repo name / id
    }

    const entryRefLower = (entry.ref || '').toLowerCase();
    const entrySubpathLower = (entry.subpath || '').toLowerCase();

    const exactDuplicate = this.customApps.find(
      (c) => c.repo.toLowerCase() === entry.repo.toLowerCase()
        && (c.subpath || '').toLowerCase() === entrySubpathLower
        && (c.ref || '').toLowerCase() === entryRefLower,
    );
    if (exactDuplicate) {
      throw new Error(this.t('errors.repoAlreadyExists', {
        repo: entry.ref ? `${entry.repo} (${entry.ref})` : entry.repo,
      }));
    }

    // If another branch/ref of the same Homey App ID is already tracked, disambiguate the catalog entry ID
    const idCollision = this.getAllRepos().some((r) => r.id.toLowerCase() === entry.id.toLowerCase());
    if (idCollision) {
      const suffix = entry.ref || entry.subpath || String(Date.now());
      entry.id = `${entry.id}@${suffix}`;
    }

    if (latest) {
      this.remoteStatus[entry.id] = latest;
      await this.storage.set('remoteStatus', this.remoteStatus);
    }

    this.customApps.push(entry);
    await this.storage.set('customApps', this.customApps);

    // Best-effort sync of custom_apps.json + backup.json to SSH sandbox or Docker server
    await this.syncCustomAppsToBackend();
    await this.syncBackupToBackend();

    await this.reconcileRepoCount();
    await this.pushCapabilities();
    this.addLog(this.t('webui.toasts.repoAdded', { repo: `${entry.name} (${entry.repo})` }), 'success');
    return entry;
  }

  /**
   * Remove a repository from `custom_apps.json`.
   *
   * @param {string} idOrRepo
   */
  async removeCustomRepo(idOrRepo) {
    const needle = String(idOrRepo || '').trim().toLowerCase();
    const index = this.customApps.findIndex(
      (c) => c.id.toLowerCase() === needle || c.repo.toLowerCase() === needle,
    );
    if (index === -1) {
      throw new Error(this.t('errors.repoNotFound', { id: idOrRepo }));
    }

    const [removed] = this.customApps.splice(index, 1);
    await this.storage.set('customApps', this.customApps);
    await this.syncCustomAppsToBackend();
    await this.syncBackupToBackend();
    await this.reconcileRepoCount();
    await this.pushCapabilities();
    return removed;
  }

  async syncCustomAppsToBackend() {
    try {
      const mode = this.getBackendMode();
      if (mode === 'docker' && this.docker.url) {
        await this.docker.syncCustomApps(this.customApps);
      } else if (mode === 'ssh' && this.ssh.host && this.ssh.privateKey) {
        await this.ssh.syncCustomApps(this.customApps);
      }
    } catch (_) {
      // Non-fatal: device store remains source of truth
    }
  }

  /**
   * Build a portable JSON backup object containing all custom repositories and installed apps tracked by AppFetch.
   */
  exportBackup() {
    return {
      schemaVersion: 1,
      exportedAt: new Date().toISOString(),
      appId: APP_MANIFEST_META.id,
      appVersion: APP_MANIFEST_META.version,
      customApps: this.customApps.map((c) => ({
        id: c.id,
        name: c.name,
        repo: c.repo,
        ref: c.ref || '',
        subpath: c.subpath || '',
        runNpmInstall: c.runNpmInstall !== false,
        description: c.description || '',
      })),
      installedApps: { ...this.installedApps },
    };
  }

  /**
   * Best-effort mirror of backup.json onto the SSH sandbox persistent /home directory.
   */
  async syncBackupToBackend() {
    try {
      const mode = this.getBackendMode();
      if (mode === 'ssh' && this.ssh.host && this.ssh.privateKey && typeof this.ssh.writeRemoteBackup === 'function') {
        await this.ssh.writeRemoteBackup(this.exportBackup());
      }
    } catch (_) {
      // Non-fatal
    }
  }

  /**
   * Explicitly create and persist a backup to the SSH sandbox (used by the `create_backup` Flow action).
   */
  async createBackup() {
    await this.syncClientConfig();
    const backup = this.exportBackup();
    const mode = this.getBackendMode();

    if (mode === 'ssh') {
      if (!this.ssh.host || !this.ssh.privateKey || typeof this.ssh.writeRemoteBackup !== 'function') {
        throw new Error(this.t('errors.sshNotConfigured'));
      }
      await this.ssh.writeRemoteBackup(backup);
    }

    this.addLog(
      this.t('logs.backupCreated', {
        custom: backup.customApps.length,
        installed: Object.keys(backup.installedApps).length,
      }),
      'success',
    );
    return backup;
  }

  /**
   * Read the mirrored backup.json from the SSH sandbox if available.
   */
  async getRemoteBackupInfo() {
    await this.syncClientConfig();
    if (this.getBackendMode() !== 'ssh' || !this.ssh.host || !this.ssh.privateKey || typeof this.ssh.readRemoteBackup !== 'function') {
      return { available: false };
    }
    const backup = await this.ssh.readRemoteBackup();
    if (!backup || typeof backup !== 'object') {
      return { available: false };
    }
    return {
      available: true,
      exportedAt: backup.exportedAt || null,
      customCount: Array.isArray(backup.customApps) ? backup.customApps.length : 0,
      installedCount: backup.installedApps && typeof backup.installedApps === 'object'
        ? Object.keys(backup.installedApps).length
        : 0,
    };
  }

  /**
   * Restore custom repositories and installed apps from a backup payload (or from SSH sandbox backup.json),
   * then reconcile both against the actual apps installed on Homey and the AppFetch catalog.
   *
   * @param {Record<string, any> | null} rawBackup
   * @param {{ fromSandbox?: boolean, skipUpdateCheck?: boolean }} [options]
   */
  async restoreBackup(rawBackup, options = {}) {
    await this.syncClientConfig();

    let backup = rawBackup;
    if (options.fromSandbox) {
      if (this.getBackendMode() !== 'ssh' || !this.ssh.host || !this.ssh.privateKey || typeof this.ssh.readRemoteBackup !== 'function') {
        throw new Error(this.t('errors.noRemoteBackup'));
      }
      backup = await this.ssh.readRemoteBackup();
      if (!backup) {
        throw new Error(this.t('errors.noRemoteBackup'));
      }
    }

    if (!backup || typeof backup !== 'object' || (!Array.isArray(backup.customApps) && typeof backup.installedApps !== 'object')) {
      throw new Error(this.t('errors.invalidBackup'));
    }

    this.addLog(this.t('logs.restoringBackup'), 'info');

    // Ensure default list is loaded first so we can distinguish default vs custom apps cleanly
    if (this.defaultApps.length === 0) {
      try {
        await this.refreshDefaultList();
      } catch (_) {
        // Non-fatal
      }
    }

    // 1. Restore customApps (merge without duplicates)
    const customById = new Map(this.customApps.map((c) => [c.id.toLowerCase(), c]));
    let restoredCustomCount = 0;
    if (Array.isArray(backup.customApps)) {
      for (const item of backup.customApps) {
        try {
          const normalized = normalizeRepoEntry(item, 'custom');
          customById.set(normalized.id.toLowerCase(), normalized);
          restoredCustomCount += 1;
        } catch (_) {
          // Skip invalid entry
        }
      }
    }

    // 2. Restore installedApps & ensure every installed app with a repo is tracked in default or custom list
    const defaultIds = new Set(this.defaultApps.map((a) => a.id.toLowerCase()));
    const restoredInstalled = { ...this.installedApps };
    if (backup.installedApps && typeof backup.installedApps === 'object') {
      for (const [appId, entry] of Object.entries(backup.installedApps)) {
        if (!entry || typeof entry !== 'object') continue;
        const id = (entry.id || appId || '').trim();
        if (!id) continue;
        restoredInstalled[id] = {
          id,
          name: entry.name || id,
          repo: entry.repo || '',
          ref: entry.ref || '',
          subpath: entry.subpath || '',
          version: entry.version || 'unknown',
          commitSha: entry.commitSha || '',
          installedAt: entry.installedAt || new Date().toISOString(),
        };

        // Keep AppFetch repo list consistent: if installed app has a repo not in default/custom, add to custom
        if (entry.repo && !defaultIds.has(id.toLowerCase()) && !customById.has(id.toLowerCase())) {
          try {
            const normalized = normalizeRepoEntry({
              id,
              name: entry.name || id,
              repo: entry.repo,
              ref: entry.ref || '',
              subpath: entry.subpath || '',
              runNpmInstall: true,
            }, 'custom');
            customById.set(normalized.id.toLowerCase(), normalized);
            restoredCustomCount += 1;
          } catch (_) {
            // Skip invalid repo string
          }
        }
      }
    }

    this.customApps = Array.from(customById.values());

    // 3. Live verification against apps actually installed on Homey
    let homeyChecked = false;
    const verifiedInstalled = [];
    const versionSynced = [];
    const removedMissing = [];
    const discoveredOnHomey = [];

    let liveHomeyApps = null;
    if (this.getBackendMode() === 'ssh' && this.ssh.host && this.ssh.privateKey && typeof this.ssh.listInstalledHomeyApps === 'function') {
      try {
        liveHomeyApps = await this.ssh.listInstalledHomeyApps();
      } catch (_) {
        liveHomeyApps = null;
      }
    }

    if (liveHomeyApps && typeof liveHomeyApps === 'object') {
      homeyChecked = true;

      // Verify every restored installed app actually exists on Homey
      for (const [appId, entry] of Object.entries(restoredInstalled)) {
        const live = liveHomeyApps[appId];
        if (!live) {
          delete restoredInstalled[appId];
          removedMissing.push(appId);
        } else {
          if (live.version && live.version !== entry.version) {
            versionSynced.push({ id: appId, from: entry.version, to: live.version });
            entry.version = live.version;
            // Clear stale commitSha when version changed externally so update check stays accurate
            entry.commitSha = '';
          }
          verifiedInstalled.push(appId);
        }
      }

      // Discover any known AppFetch apps that are installed on Homey (CLI/dev) but missing from backup
      for (const repo of this.getAllRepos()) {
        const live = liveHomeyApps[repo.id];
        if (live && !restoredInstalled[repo.id] && live.origin !== 'appstore') {
          restoredInstalled[repo.id] = {
            id: repo.id,
            name: repo.name || live.name || repo.id,
            repo: repo.repo,
            ref: repo.ref || '',
            subpath: repo.subpath || '',
            version: live.version || 'unknown',
            commitSha: '',
            installedAt: new Date().toISOString(),
          };
          discoveredOnHomey.push(repo.id);
        }
      }
    }

    this.installedApps = restoredInstalled;
    await this.storage.set('customApps', this.customApps);
    await this.storage.set('installedApps', this.installedApps);
    await this.syncCustomAppsToBackend();
    await this.syncBackupToBackend();
    await this.reconcileRepoCount();

    if (!options.skipUpdateCheck) {
      try {
        await this.checkForUpdates({ refreshDefaultList: false });
      } catch (_) {
        await this.pushCapabilities();
      }
    } else {
      await this.pushCapabilities();
    }

    this.addLog(
      this.t('logs.backupRestored', {
        custom: this.customApps.length,
        installed: Object.keys(this.installedApps).length,
        removed: removedMissing.length,
        discovered: discoveredOnHomey.length,
      }),
      'success',
    );

    return {
      restoredCustomCount,
      totalCustomCount: this.customApps.length,
      totalInstalledCount: Object.keys(this.installedApps).length,
      verifiedInstalled,
      versionSynced,
      removedMissing,
      discoveredOnHomey,
      homeyChecked,
      snapshot: this.getAppsSnapshot(),
    };
  }

  /**
   * Install or update a single app by ID or `owner/repo`.
   *
   * @param {string} idOrRepo
   */
  async installApp(idOrRepo) {
    if (this.installingAppId) {
      throw new Error(this.t('errors.installInProgress'));
    }

    const entry = this.findRepo(idOrRepo);
    if (!entry) {
      throw new Error(this.t('errors.repoNotFound', { id: idOrRepo }));
    }

    await this.syncClientConfig();
    this.installingAppId = entry.id;
    this.emit('state_changed', this.getAppsSnapshot());

    const remote = this.remoteStatus[entry.id];
    const targetRef = (entry.ref && entry.ref.trim()) || (remote && remote.latestRef) || '';
    const mode = this.getBackendMode();
    const isSelfUpdate = entry.id.toLowerCase() === APP_MANIFEST_META.id.toLowerCase();

    this.addLog(this.t('logs.startingInstall', { name: entry.name, repo: entry.repo }), 'info');

    // Before self-updating AppFetch itself, automatically create a sandbox backup and record
    // `pendingSelfUpdate` so state finishes cleanly after Homey restarts the app process.
    if (isSelfUpdate) {
      this.addLog(this.t('logs.selfUpdatePreBackup'), 'info');
      await this.syncBackupToBackend();
      await this.storage.set('pendingSelfUpdate', {
        id: APP_MANIFEST_META.id,
        name: entry.name,
        repo: entry.repo,
        ref: targetRef,
        subpath: entry.subpath || '',
        commitSha: (remote && remote.commitSha) || '',
        startedAt: new Date().toISOString(),
      });
    }

    try {
      const onLog = (line, level = 'info') => {
        this.addLog(line, level);
        this.addAppLog(entry.id, line, level === 'warn' || level === 'error' ? 'stderr' : 'info');
      };
      let result;

      if (mode === 'docker') {
        result = await this.docker.installApp(entry, { targetRef, onLog });
      } else {
        result = await this.ssh.installApp(entry, { targetRef, isSelfUpdate, onLog });
      }

      if (isSelfUpdate) {
        await this.storage.set('pendingSelfUpdate', null);
      }

      const installedVersion = result.version || (remote && remote.latestVersion) || targetRef || 'latest';
      this.installedApps[entry.id] = {
        id: entry.id,
        name: entry.name,
        repo: entry.repo,
        ref: targetRef,
        subpath: entry.subpath || '',
        version: installedVersion,
        commitSha: result.commitSha || (remote && remote.commitSha) || '',
        installedAt: new Date().toISOString(),
      };

      if (!this.remoteStatus[entry.id]) {
        this.remoteStatus[entry.id] = {
          latestVersion: installedVersion,
          latestRef: targetRef || 'main',
          commitSha: result.commitSha || '',
          releaseUrl: `https://github.com/${entry.repo}`,
          sourceType: 'commit',
          checkedAt: new Date().toISOString(),
        };
        await this.storage.set('remoteStatus', this.remoteStatus);
      }

      delete this.notifiedUpdates[entry.id];
      await this.storage.set('installedApps', this.installedApps);
      await this.storage.set('notifiedUpdates', this.notifiedUpdates);
      await this.syncBackupToBackend();

      this.backendOnline = true;
      this.lastBackendError = '';

      const snap = this.getAppsSnapshot();
      if (snap.stats.updatesAvailable !== this.lastUpdatesCount) {
        this.lastUpdatesCount = snap.stats.updatesAvailable;
        await this.storage.set('lastUpdatesCount', this.lastUpdatesCount);
        await this.onTrigger('updates_available_changed', {
          updates_available: this.lastUpdatesCount,
        });
      }

      await this.pushCapabilities();
      this.addLog(this.t('logs.installSucceeded', { name: entry.name, version: installedVersion }), 'success');
      this.addAppLog(entry.id, this.t('logs.installSucceeded', { name: entry.name, version: installedVersion }), 'success');

      // Refresh live Homey app inventory in background so origin/version badges update immediately
      this.refreshHomeyApps().catch(() => {});

      await this.onTrigger('install_succeeded', {
        app_name: entry.name,
        version: installedVersion,
      });

      return this.installedApps[entry.id];
    } catch (err) {
      if (isSelfUpdate) {
        await this.storage.set('pendingSelfUpdate', null).catch(() => {});
      }
      const errorMsg = err.message || String(err);
      this.addLog(this.t('logs.installFailed', { name: entry.name, error: errorMsg }), 'error');
      this.addAppLog(entry.id, this.t('logs.installFailed', { name: entry.name, error: errorMsg }), 'error');
      await this.onTrigger('install_failed', {
        app_name: entry.name,
        error: errorMsg,
      });
      throw err;
    } finally {
      this.installingAppId = null;
      this.emit('state_changed', this.getAppsSnapshot());
    }
  }

  /**
   * Explicitly query Homey for all currently installed apps (Store + CLI + AppFetch) and persist snapshot.
   */
  async refreshHomeyApps() {
    await this.syncClientConfig();
    if (this.getBackendMode() !== 'ssh' || !this.ssh.host || !this.ssh.privateKey || typeof this.ssh.listInstalledHomeyApps !== 'function') {
      return this.homeyApps;
    }
    const live = await this.ssh.listInstalledHomeyApps();
    if (live && typeof live === 'object') {
      this.homeyApps = live;
      await this.storage.set('homeyApps', this.homeyApps);
      this.emit('state_changed', this.getAppsSnapshot());
    }
    return this.homeyApps;
  }

  /**
   * Get detailed live status, usage, origin, and debug availability for a specific app (for Dozzle-style log page).
   *
   * @param {string} appId
   */
  async getAppDetails(appId) {
    await this.syncClientConfig();
    const id = String(appId || '').trim();
    const baseId = id.split('@')[0];

    let liveApps = this.homeyApps;
    if (this.getBackendMode() === 'ssh' && this.ssh.host && this.ssh.privateKey && typeof this.ssh.listInstalledHomeyApps === 'function') {
      try {
        const fresh = await this.ssh.listInstalledHomeyApps();
        if (fresh) {
          this.homeyApps = fresh;
          liveApps = fresh;
          await this.storage.set('homeyApps', this.homeyApps);
        }
      } catch (_) {}
    }

    const live = liveApps[id] || liveApps[baseId] || null;
    const repo = this.findRepo(id) || this.findRepo(baseId) || null;
    const installed = this.installedApps[id] || this.installedApps[baseId] || null;
    const managedByAppFetch = Boolean(installed);
    const originType = classifyHomeyOrigin(live, managedByAppFetch);

    let usage = null;
    if (live && this.getBackendMode() === 'ssh' && this.ssh.host && this.ssh.privateKey && typeof this.ssh.getHomeyAppUsage === 'function') {
      try {
        usage = await this.ssh.getHomeyAppUsage(live.id);
      } catch (_) {
        usage = null;
      }
    }

    const isSelf = baseId.toLowerCase() === APP_MANIFEST_META.id.toLowerCase();
    const hasRepo = Boolean((repo && repo.repo) || (installed && installed.repo));

    return {
      id,
      homeyAppId: (live && live.id) || baseId,
      name: (live && live.name) || (repo && repo.name) || (installed && installed.name) || id,
      version: (live && live.version) || (installed && installed.version) || '',
      origin: (live && live.origin) || (managedByAppFetch ? 'devkit_install' : 'unknown'),
      originType,
      channel: (live && live.channel) || 'live',
      state: (live && live.state) || (live ? 'running' : 'not_installed'),
      enabled: live ? live.enabled : false,
      crashedMessage: (live && live.crashedMessage) || '',
      author: (live && live.author) || '',
      repo: (repo && repo.repo) || (installed && installed.repo) || '',
      ref: (repo && repo.ref) || (installed && installed.ref) || '',
      managedByAppFetch,
      hasRepo,
      canLiveDebug: hasRepo && !isSelf && this.getBackendMode() === 'ssh',
      debugActive: Boolean(this.activeDebugRun && (this.activeDebugRun.appId === id || this.activeDebugRun.appId === baseId)),
      activeDebugAppId: this.activeDebugRun ? this.activeDebugRun.appId : null,
      usage,
    };
  }

  /**
   * Restart a Homey app via Homey API and log the action to its per-app log stream.
   *
   * @param {string} appId
   */
  async restartHomeyApp(appId) {
    await this.syncClientConfig();
    const baseId = String(appId || '').split('@')[0];
    if (this.getBackendMode() !== 'ssh' || !this.ssh.host || !this.ssh.privateKey) {
      throw new Error(this.t('errors.sshNotConfigured'));
    }
    this.addAppLog(appId, this.t('logs.restartingApp', { id: baseId }), 'system');
    await this.ssh.restartHomeyApp(baseId);
    this.addAppLog(appId, this.t('logs.appRestarted', { id: baseId }), 'success');
    await this.refreshHomeyApps().catch(() => {});
    return { ok: true };
  }

  /**
   * Start live Dozzle-style `homey app run --remote` debug logs for a GitHub app managed by AppFetch.
   *
   * @param {string} appId
   */
  async startDebugRun(appId) {
    if (this.installingAppId) {
      throw new Error(this.t('errors.installInProgress'));
    }
    const id = String(appId || '').trim();
    const baseId = id.split('@')[0];
    if (baseId.toLowerCase() === APP_MANIFEST_META.id.toLowerCase()) {
      const err = new Error(this.t('errors.cannotDebugSelf'));
      err.statusCode = 400;
      throw err;
    }
    if (this.getBackendMode() !== 'ssh') {
      const err = new Error(this.t('errors.debugSshOnly'));
      err.statusCode = 400;
      throw err;
    }

    const repo = this.findRepo(id) || this.findRepo(baseId);
    const installed = this.installedApps[id] || this.installedApps[baseId];
    const entry = repo || (installed && installed.repo ? {
      id,
      name: installed.name || id,
      repo: installed.repo,
      ref: installed.ref || '',
      subpath: installed.subpath || '',
      runNpmInstall: true,
    } : null);

    if (!entry) {
      const err = new Error(this.t('errors.debugRequiresAppFetchRepo'));
      err.statusCode = 400;
      throw err;
    }

    await this.stopDebugRun({ reinstall: false });
    await this.syncClientConfig();

    const remote = this.remoteStatus[entry.id];
    const targetRef = (entry.ref && entry.ref.trim()) || (remote && remote.latestRef) || '';

    this.addAppLog(id, this.t('logs.startingDebugStream', { name: entry.name }), 'system');

    const handle = await this.ssh.startAppDebugRun(entry, {
      targetRef,
      onLog: (line, streamType) => {
        this.addAppLog(id, line, streamType || 'stdout');
      },
      onClose: (code) => {
        if (this.activeDebugRun && this.activeDebugRun.appId === id) {
          this.activeDebugRun = null;
          this.addAppLog(id, this.t('logs.debugStreamStopped', { code }), 'system');
          this.emit('debug_state', { appId: id, active: false });
          this.emit('state_changed', this.getAppsSnapshot());
        }
      },
      onError: (err) => {
        this.addAppLog(id, err.message || String(err), 'error');
      },
    });

    this.activeDebugRun = {
      appId: id,
      entry,
      startedAt: new Date().toISOString(),
      stop: handle.stop,
    };
    this.emit('debug_state', { appId: id, active: true });
    this.emit('state_changed', this.getAppsSnapshot());

    return { ok: true, appId: id, active: true };
  }

  /**
   * Stop any active live debug stream (and optionally restore the persistent `homey app install` afterwards).
   *
   * @param {{ reinstall?: boolean }} [options]
   */
  async stopDebugRun(options = {}) {
    if (!this.activeDebugRun) {
      return { ok: true, stopped: false };
    }
    const { appId, stop } = this.activeDebugRun;
    this.activeDebugRun = null;
    try {
      stop();
    } catch (_) {}

    this.addAppLog(appId, this.t('logs.debugStreamStopped', { code: 0 }), 'system');
    this.emit('debug_state', { appId, active: false });
    this.emit('state_changed', this.getAppsSnapshot());

    if (options.reinstall) {
      // Wait briefly for `homey app run` cleanup before running persistent `homey app install`
      await new Promise((r) => setTimeout(r, 2000));
      await this.installApp(appId);
    }

    return { ok: true, stopped: true, appId };
  }

  /**
   * Install all apps that currently have an update available.
   */
  async installAllUpdates() {
    const snap = this.getAppsSnapshot();
    const pending = snap.installedApps.filter((a) => a.updateAvailable);

    if (pending.length === 0) {
      this.addLog(this.t('logs.noUpdatesToInstall'), 'info');
      return { installed: [], failed: [] };
    }

    this.addLog(this.t('logs.installingAllUpdates', { count: pending.length }), 'info');
    const installed = [];
    const failed = [];

    for (const app of pending) {
      try {
        const res = await this.installApp(app.id);
        installed.push(res);
      } catch (err) {
        failed.push({ id: app.id, name: app.name, error: err.message });
      }
    }

    return { installed, failed };
  }

  /**
   * Check whether a specific app is installed (used by `app_is_installed` condition).
   */
  isAppInstalled(appId) {
    return Boolean(this.installedApps[appId]);
  }

  /**
   * Check whether a specific app has an update available (used by `app_has_update` condition).
   */
  doesAppHaveUpdate(appId) {
    return hasUpdateAvailable(this.installedApps[appId], this.remoteStatus[appId]);
  }

  /**
   * Provide autocomplete options for Homey Flow cards.
   *
   * @param {string} query
   */
  getAutocompleteApps(query = '') {
    const q = String(query || '').trim().toLowerCase();
    return this.getAllRepos()
      .filter((r) => !q
        || r.name.toLowerCase().includes(q)
        || r.id.toLowerCase().includes(q)
        || r.repo.toLowerCase().includes(q))
      .map((r) => ({
        id: r.id,
        name: r.name,
        description: r.repo,
      }));
  }
}

module.exports = {
  AppManager,
  formatLastCheck,
  computeNextWindowRun,
  classifyHomeyOrigin,
};
