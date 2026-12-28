// $.state contract of cc-a2a-peer: values held by the host for the session,
// surviving a plugin reload, so the copies before and after one can coordinate.

// Bumped by each loaded copy at session.start; a copy that sees a newer one has
// been replaced (a /reload-plugins or an update) and retires.
export type Generation = number

declare module 'claude-code' {
  interface PluginState {
    'cc-a2a-peer': { generation: Generation }
  }
}
