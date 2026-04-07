/**
 * EduPulse — realtimeService.js
 * Supabase Realtime: one channel, postgres_changes on students + behaviors.
 */
(function (global) {
  'use strict';

  var RealtimeService = {
    _channel: null,

    subscribe: function (client, handlers) {
      if (!client || typeof client.channel !== 'function') return null;
      var onDatabaseChange = handlers && handlers.onDatabaseChange;

      if (this._channel) {
        try {
          client.removeChannel(this._channel);
        } catch (e) {}
        this._channel = null;
      }

      var ch = client
        .channel('edupulse-sync')
        .on(
          'postgres_changes',
          { event: '*', schema: 'public', table: 'students' },
          function (payload) {
            if (onDatabaseChange) onDatabaseChange({ table: 'students', payload: payload });
          }
        )
        .on(
          'postgres_changes',
          { event: '*', schema: 'public', table: 'behaviors' },
          function (payload) {
            if (onDatabaseChange) onDatabaseChange({ table: 'behaviors', payload: payload });
          }
        )
        .subscribe(function (status) {
          if (global.EduPulseSyncBrain && typeof global.EduPulseSyncBrain._onChannelStatus === 'function') {
            global.EduPulseSyncBrain._onChannelStatus(status);
          }
        });

      this._channel = ch;
      return ch;
    },

    unsubscribe: function (client) {
      if (!this._channel || !client) return;
      try {
        client.removeChannel(this._channel);
      } catch (e) {}
      this._channel = null;
    },
  };

  global.RealtimeService = RealtimeService;
})(typeof window !== 'undefined' ? window : globalThis);
