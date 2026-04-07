/**
 * EduPulse — dataService.js
 * Supabase CRUD + offline queue. Expects tables:
 *
 *   students (id text PK, class_id text, data jsonb, updated_at bigint)
 *   behaviors (id text PK, class_id text, data jsonb, updated_at bigint)
 *
 * Enable Realtime for both in Supabase Dashboard → Database → Replication.
 */
(function (global) {
  'use strict';

  var QUEUE_KEY = 'ep_rt_pending_ops';

  function getClient() {
    var c = global.supabase;
    return c && typeof c.from === 'function' ? c : null;
  }

  function classId() {
    try {
      return global.ClassManager.activeId();
    } catch (e) {
      return 'default';
    }
  }

  function studentsKey(cid) {
    return 'ep_students_' + cid;
  }

  function eventsKey(cid) {
    return 'ep_events_' + cid;
  }

  var DataService = {
    _debounceStudents: null,
    _debounceEvents: null,
    STUDENT_DEBOUNCE_MS: 450,
    EVENT_DEBOUNCE_MS: 800,

    getQueueLength: function () {
      try {
        var q = JSON.parse(global.localStorage.getItem(QUEUE_KEY) || '[]');
        return Array.isArray(q) ? q.length : 0;
      } catch (e) {
        return 0;
      }
    },

    _readQueue: function () {
      try {
        var q = JSON.parse(global.localStorage.getItem(QUEUE_KEY) || '[]');
        return Array.isArray(q) ? q : [];
      } catch (e) {
        return [];
      }
    },

    _writeQueue: function (arr) {
      try {
        global.localStorage.setItem(QUEUE_KEY, JSON.stringify(arr));
      } catch (e) {}
    },

    enqueue: function (op) {
      var q = this._readQueue();
      q.push(Object.assign({}, op, { ts: Date.now() }));
      this._writeQueue(q);
      try {
        if (global.SyncBrain && global.SyncBrain._updatePendingBadge) {
          global.SyncBrain._updatePendingBadge();
        }
      } catch (e) {}
    },

    flushOfflineQueue: async function () {
      var self = this;
      var client = getClient();
      if (!client || !global.navigator.onLine) return;
      var q = this._readQueue();
      if (!q.length) return;
      this._writeQueue([]);
      var failed = [];
      for (var i = 0; i < q.length; i++) {
        var op = q[i];
        try {
          if (op.type === 'students') await self._pushStudentsNow(op.classId, op.rows);
          else if (op.type === 'behaviors') await self._pushBehaviorsNow(op.classId, op.rows);
        } catch (e) {
          failed.push(op);
        }
      }
      if (failed.length) {
        var rest = this._readQueue();
        this._writeQueue(failed.concat(rest));
      }
      try {
        if (global.SyncBrain && global.SyncBrain._updatePendingBadge) {
          global.SyncBrain._updatePendingBadge();
        }
      } catch (e) {}
    },

    pushLocalSnapshot: async function (cid) {
      cid = cid || classId();
      if (!getClient()) return;
      var st = [];
      var ev = [];
      try {
        st = global.StorageManager.getStudents() || [];
      } catch (e) {}
      try {
        ev = global.StorageManager.getEvents() || [];
      } catch (e) {}
      try {
        await this._pushStudentsNow(cid, st);
        await this._pushBehaviorsNow(cid, ev);
      } catch (e) {
        console.warn('[DataService] pushLocalSnapshot', e);
      }
    },

    _pushStudentsNow: async function (cid, students) {
      var client = getClient();
      if (!client) throw new Error('No Supabase client');
      var rows = (students || []).map(function (s) {
        return {
          id: String(s.id),
          class_id: cid,
          data: s,
          updated_at: Date.now(),
        };
      });
      if (!rows.length) return;
      var res = await client.from('students').upsert(rows, { onConflict: 'id' });
      if (res.error) throw res.error;
    },

    _pushBehaviorsNow: async function (cid, events) {
      var client = getClient();
      if (!client) throw new Error('No Supabase client');
      var rows = (events || []).map(function (ev) {
        return {
          id: String(ev.id),
          class_id: cid,
          data: ev,
          updated_at: Date.now(),
        };
      });
      if (!rows.length) return;
      var res = await client.from('behaviors').upsert(rows, { onConflict: 'id' });
      if (res.error) throw res.error;
    },

    _schedulePushStudents: function (cid) {
      var self = this;
      clearTimeout(this._debounceStudents);
      this._debounceStudents = setTimeout(function () {
        self._flushStudentsOut(cid);
      }, this.STUDENT_DEBOUNCE_MS);
    },

    _schedulePushEvents: function (cid) {
      var self = this;
      clearTimeout(this._debounceEvents);
      this._debounceEvents = setTimeout(function () {
        self._flushEventsOut(cid);
      }, this.EVENT_DEBOUNCE_MS);
    },

    _flushStudentsOut: async function (cid) {
      var rows = [];
      try {
        rows = global.StorageManager.getStudents() || [];
      } catch (e) {}
      var client = getClient();
      if (!client || !global.navigator.onLine) {
        this.enqueue({ type: 'students', classId: cid, rows: rows });
        return;
      }
      try {
        await this._pushStudentsNow(cid, rows);
      } catch (e) {
        this.enqueue({ type: 'students', classId: cid, rows: rows });
      }
    },

    _flushEventsOut: async function (cid) {
      var rows = [];
      try {
        rows = global.StorageManager.getEvents() || [];
      } catch (e) {}
      var client = getClient();
      if (!client || !global.navigator.onLine) {
        this.enqueue({ type: 'behaviors', classId: cid, rows: rows });
        return;
      }
      try {
        await this._pushBehaviorsNow(cid, rows);
      } catch (e) {
        this.enqueue({ type: 'behaviors', classId: cid, rows: rows });
      }
    },

    onLocalStorageWrite: function (key, val) {
      var cid = classId();
      if (key === studentsKey(cid)) {
        this._schedulePushStudents(cid);
        return;
      }
      if (key === eventsKey(cid)) {
        this._schedulePushEvents(cid);
        return;
      }
    },

    pullClassData: async function (cid) {
      cid = cid || classId();
      var client = getClient();
      if (!client) return;
      try {
        if (global.SyncEngine) global.SyncEngine._pullInProgress = true;
      } catch (e) {}

      try {
        var stRes = await client.from('students').select('data').eq('class_id', cid);
        var beRes = await client.from('behaviors').select('data').eq('class_id', cid);
        if (stRes.error) throw stRes.error;
        if (beRes.error) throw beRes.error;

        var students = (stRes.data || [])
          .map(function (r) {
            return r.data;
          })
          .filter(Boolean);
        var events = (beRes.data || [])
          .map(function (r) {
            return r.data;
          })
          .filter(Boolean);

        if (students.length === 0 && events.length === 0) {
          try {
            var keep = JSON.parse(global.localStorage.getItem(studentsKey(cid)) || '[]');
            if (Array.isArray(keep) && keep.length > 0) {
              return;
            }
          } catch (e2) {}
        }

        global.localStorage.setItem(studentsKey(cid), JSON.stringify(students));
        global.localStorage.setItem(eventsKey(cid), JSON.stringify(events));

        try {
          global.StorageManager.inv(studentsKey(cid));
          global.StorageManager.inv(eventsKey(cid));
        } catch (e) {}
      } finally {
        try {
          if (global.SyncEngine) global.SyncEngine._pullInProgress = false;
        } catch (e) {}
      }
    },
  };

  global.DataService = DataService;
})(typeof window !== 'undefined' ? window : globalThis);
