/**
 * EduPulse — syncBrain.js
 * Event-driven UI: debounced pull from Supabase + full UI refresh.
 * Connection status: 🟢 Connected / 🟡 Connecting / 🔴 Offline
 */
(function (global) {
  'use strict';

  var DEBOUNCE_MS = 300;

  function invalidateCaches() {
    try {
      global.StorageManager.invAll();
    } catch (e) {}
    try {
      global.StudentManager.inv();
    } catch (e) {}
    try {
      global.Analytics.invalidate();
    } catch (e) {}
    try {
      global.InsightEngine.invalidate();
    } catch (e) {}
    try {
      global.EventCache.invalidate();
    } catch (e) {}
  }

  function refreshAllUI() {
    var scr = '';
    try {
      scr = global.App._currentScreen;
    } catch (e) {}
    try {
      global.UI.renderStudents();
    } catch (e) {}
    try {
      global.UI.renderDashboard();
    } catch (e) {}
    try {
      global.UI.renderReports();
    } catch (e) {}
    try {
      global.UI.renderAnalytics();
    } catch (e) {}
    try {
      global.UI.renderLeaderboard();
    } catch (e) {}
    try {
      global.UI.renderInsights();
      global.UI.renderMiniLeaderboard();
      global.UI._refreshHeaderStats();
    } catch (e) {}
    if (scr === 'students') {
      try {
        global.UI.renderStudents();
      } catch (e) {}
    }
    if (scr === 'dashboard') {
      try {
        global.UI.renderDashboard();
      } catch (e) {}
    }
    if (scr === 'reports') {
      try {
        global.UI.renderReports();
      } catch (e) {}
    }
  }

  /** Public: schedule debounced remote pull + UI rebuild (no page reload). */
  function scheduleDebouncedRefresh() {
    EduPulseSyncBrain.scheduleRefresh();
  }

  global.reloadStudents = function () {
    scheduleDebouncedRefresh();
  };
  global.reloadDashboard = function () {
    scheduleDebouncedRefresh();
  };
  global.refreshReports = function () {
    scheduleDebouncedRefresh();
  };

  var EduPulseSyncBrain = {
    _client: null,
    _debounceTimer: null,

    scheduleRefresh: function () {
      var self = this;
      clearTimeout(this._debounceTimer);
      this._debounceTimer = setTimeout(function () {
        self._runRefresh();
      }, DEBOUNCE_MS);
    },

    _runRefresh: async function () {
      if (!global.DataService || !global.ClassManager) return;
      var cid = global.ClassManager.activeId();
      try {
        await global.DataService.pullClassData(cid);
        invalidateCaches();
        refreshAllUI();
        try {
          if (global.SyncEngine && global.SyncEngine._computeRealState) {
            global.SyncEngine._computeRealState();
          }
        } catch (e) {}
      } catch (e) {
        console.warn('[EduPulseSyncBrain] refresh failed', e);
      }
    },

    _onChannelStatus: function (status) {
      if (status === 'SUBSCRIBED') {
        this._setConnStatus('connected', '🟢 Live');
        try {
          global.DataService.flushOfflineQueue();
        } catch (e) {}
        this.scheduleRefresh();
        return;
      }
      if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT' || status === 'CLOSED') {
        if (global.navigator.onLine) {
          this._setConnStatus('connecting', '🟡 Reconnecting…');
        } else {
          this._setConnStatus('offline', '🔴 Offline');
        }
      }
    },

    _setConnStatus: function (state, label) {
      var el = global.document.getElementById('realtime-conn-status');
      if (!el) return;
      el.textContent = label;
      el.className = 'realtime-conn-status ' + state;
    },

    init: function (client) {
      this._client = client;
      this._setConnStatus('connecting', '🟡 Connecting…');
      if (global.RealtimeService) {
        global.RealtimeService.subscribe(client, {
          onDatabaseChange: function () {
            EduPulseSyncBrain.scheduleRefresh();
          },
        });
      }
      global.DataService.flushOfflineQueue().catch(function () {});
    },

    destroy: function () {
      clearTimeout(this._debounceTimer);
      if (this._client && global.RealtimeService) {
        global.RealtimeService.unsubscribe(this._client);
      }
      this._client = null;
      this._setConnStatus('offline', '🔴 Offline');
    },
  };

  global.EduPulseSyncBrain = EduPulseSyncBrain;
})(typeof window !== 'undefined' ? window : globalThis);
