// $.state contract of cc-a2a-peer: values held by the host for the session,
// surviving a plugin reload, so the copies before and after one can coordinate.

// Bumped by each loaded copy at session.start; a copy that sees a newer one has
// been replaced (a /reload-plugins or an update) and retires.
export type Generation = number

// True while a copy of this session runs the connection loop. A reloaded copy
// connects at once only when the copy it replaces was connected, so a reload
// inside an idle pre-started (spare) background session does not connect it.
export type Active = boolean

declare module 'claude-code' {
  interface PluginState {
    'cc-a2a-peer': { generation: Generation; active: Active }
  }
}
