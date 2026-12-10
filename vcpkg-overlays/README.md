# MsQuic 2.6.0 overlay

This overlay builds MsQuic 2.6.0 because the official vcpkg registry only
lists versions through 2.4.8. A version override requires a registry entry.

The Moqtopus Git registry also publishes this port tree for consumers. Include
both `moqtopus` and `msquic` in its `packages` list.

Once the official registry includes 2.6.0, remove the `msquic` overlay and the
`overlay-ports` entry in `vcpkg-configuration.json`, then pin `msquic` to
`2.6.0` under `overrides` in `vcpkg.json`.
