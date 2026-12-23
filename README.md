# Plugins-sync

Master/slave plugin upgrade plugin (HFS 3.5+, API 14).

## Settings

Admin → Plugins → Plugins-sync → Options has **Sync communication code**, **Master Mode**, **Automatic Order Interval (hours)** (shown while Master Mode is on), **Strong Mirror** (shown while Master Mode is off), and **Debug logging** settings:

- **Sync communication code** (plain text input, built-in default): all servers that should form one master/slave group must use the same code. A fresh installation uses the built-in default so a new cluster works immediately; leave the field blank to use it. Set the same custom value on every server to restrict the group.
- Off (default) = Slave: waits for an upgrade order and does not download on its own.
- On = Master: shows the **Broadcast Upgrade Order** button. Clicking it saves the switch, broadcasts an order on the LAN, and starts serving the plugin manifest and files.
- **Automatic Order Interval (hours)** (default `6`): while in Master Mode, an order is automatically broadcast every N hours, counted from the last manual or automatic order. Set to `0` to disable automatic orders.
- **Strong Mirror** (slave only, default on): delete installed plugin folders that do not exist on the master, including their storage. Deletion is skipped when the master and slave use different operating systems or architectures. Disable to keep local extra plugins.
- **Debug logging** (default off): writes Plugins-sync diagnostics to the HFS plugin output. When off, all Plugins-sync log output is suppressed.

Every machine must install and enable v8 or newer before using the order; this build is v20. The sync protocol is version 2 (introduced in v8):

- Orders and manifests use protocol version 2: old v7 slaves ignore v8+ orders, and v8+ slaves ignore orders or manifests from older masters.
- v8+ masters reject older clients at the manifest/file endpoints.

Older versions (v7 and earlier) do not contain the platform guard, so update every node to v8 or newer before pressing **Broadcast Upgrade Order**.

Sync is version-first: a plugin whose `exports.version` matches is never downloaded or overwritten. Support files such as `worker.txt` or bundled libraries are still part of the plugin folder, so bump `exports.version` when changing them if slaves should pick up the change. v11/v12 slaves briefly used whole-folder comparison; after they update to v13 or newer they use the version-first rule. Strong Mirror deletion was introduced in v14; v15 adds the same-platform restriction. An older slave updates itself first and applies the new behavior on its next order.

## Sync communication code

All nodes in one Plugins-sync group must use the same **Sync communication code**. The built-in default is `HFS88888888`; leaving the field blank also selects it. This lets fresh installations join immediately, but the default is public, so set a custom value on every server when group isolation matters.

- A slave verifies the master's membership proof before accepting an order. If the codes differ, the slave ignores the master's UDP state.
- A master requires the same proof when serving the manifest and plugin files. While the default code is in use, legacy v17 clients without the proof are still allowed so an old cluster can upgrade itself. Once a custom code is set, a mismatched or pre-v18 client is rejected.
- The code itself is never broadcast or sent in an HTTP header; nodes exchange an HMAC-derived proof. HFS administrator access is still required to change the setting.
- The read-only `/~/plugins/Plugins-sync/status` marker used by LAN-Servers is not gated by this code and contains no code or token.

Migration path: update every node to v20 while the built-in default is active, then set the same custom code on every node. A v17 node does not send the membership proof and can still download while the default code is active, but it cannot download from a custom-code master. Default-code history: v18 used `hfs-plugins-sync-default`, v19 used `123456`, and v20 uses `HFS88888888`. A v18 or v19 node must first set its Sync communication code to `HFS88888888` (or be updated manually) before it can join a v20 default-code master.

## Plugins-Optimizer

When this plugin is running in Master Mode, Plugins-Optimizer's PluginTree settings panel also shows the **Broadcast Upgrade Order** action. Use Plugins-sync v10 or newer together with Plugins-Optimizer 42.6 or newer to get the small, non-masking confirmation box. The action button requires a Plugins-Optimizer build that supports the `pluginsOptimizerActions` event.

## LAN-Servers

Every node exposes a read-only public status marker at `/~/plugins/Plugins-sync/status`. It contains the node role, the master's current order id (when this node is master), and the id/time of the last successfully completed slave order. It contains no token or credential.

LAN-Servers can probe that marker to show whether a discovered server actually completed the current upgrade order. Plugins-sync also exposes the same information to local backend plugins through `api.customApiCall('pluginsSyncStatus')`. Both plugins remain optional to each other: removing LAN-Servers does not affect sync, and removing Plugins-sync leaves the LAN-Servers list working with its legacy version check.

## Behavior

- Master broadcasts on UDP `45654` and serves downloads through its HFS public routes; slaves discover the master automatically, with no IP configuration.
- With a positive **Automatic Order Interval**, Master broadcasts a new order automatically at that interval. The countdown starts when Master Mode is enabled, when the interval is changed, and after every manual or automatic order. Setting the interval to `0` disables automatic orders.
- Slaves check `exports.version` first:
  - Same version: skip before any platform check, download, or overwrite.
  - Different version or missing locally: download the compatible files in that plugin and overwrite.
  - If the version is missing on either side, compare the file list and sizes and skip when the plugin already matches.
- With **Strong Mirror** on, each slave deletes installed plugin folders that are not listed in the master manifest:
  - Deletion runs only when the master and slave have the same operating system and architecture. If they differ (for example a Windows master with Linux/Android slaves), extra local plugins are kept because they may be platform-specific variants.
  - The entire extra plugin folder is removed, including its `storage`.
  - Only folders containing `plugin.js` are considered; non-plugin folders and symlinked folders are kept.
  - `Plugins-sync` itself is never deleted. A manifest that does not list `Plugins-sync` is treated as incomplete, and no deletion is performed.
  - A plugin listed on the master is kept even when it is skipped on the slave by the platform guard.
  - Delete failures are logged and retried on a later order.
- During updates, `storage` folders at any depth are never downloaded or overwritten. Extra files inside a kept plugin are not cleaned up. Strong Mirror deletion of an extra plugin removes the whole folder, including its storage.
- The master never deletes plugins and never updates itself. Strong Mirror runs only on slaves.
- This plugin updates itself last; HFS reloads it automatically.
- The order stays active until the next order or until Master Mode is turned off, so slaves that were offline can catch up when they return. Failures are retried up to 3 times. Completed orders are recorded in `storage/orders.json` and are not replayed after a reload.

## Integrity and transfer queue

- The master manifest includes a size and SHA-256 digest for every file.
- Slaves verify size and SHA-256 before moving a downloaded file into the plugin folder. Downloads use a `.part` file.
- Transfers are queued per slave: plugins are updated one at a time and files inside each plugin are downloaded one at a time.
- Interrupted downloads resume with HTTP Range when the master is v16 or newer. Older masters fall back to a full download.
- Each file is retried up to 3 times with backoff before the plugin update fails. The existing order retry still applies.
- These digests protect against transfer corruption and truncation. They do not decide whether a same-version plugin is updated, and they are not a substitute for transport authentication.

## Mixed operating systems

When master and slave use different operating systems or CPU architectures, the sync becomes conservative:

- A plugin containing native executables (`.exe`, `.dll`, `.so`, `.dylib`, `.node`, extensionless ELF/PE/Mach-O files) is synced only if the master has at least one native file for the slave's OS/architecture. Otherwise the whole plugin is skipped.
- Native files for the wrong OS/architecture are filtered out. For example, Windows `.exe`/`.dll` files are not downloaded to Linux, Linux `.so` files are not downloaded to Windows, and wrong-architecture `.node` modules are not downloaded.
- A plugin whose code references Windows executables or commands (`.exe`, PowerShell, `taskkill`) without platform-aware code is skipped on non-Windows slaves. The reverse check applies to Unix commands on Windows slaves.
- Help text, config defaults, or comments mentioning paths like `ffmpeg.exe` do not by themselves make a plugin platform-specific; the detection uses actual code and native files.
- Pure JavaScript plugins and platform-aware plugins update normally.
- The same-version rule takes priority: plugins with the same `exports.version` are skipped before platform checks.
- These checks are intentionally conservative. Skipped plugins are logged when **Debug logging** is on. If a plugin is needed on a Linux server, install a Linux-compatible copy of that plugin on the Linux machine and manage it locally.

## Network requirements

- Same LAN, and only one Master should be enabled.
- Allow `hfs.exe` to use UDP `45654` (slaves receive orders) and the HFS HTTP port (slaves download files).
- The master serves downloads on the same HTTP port as HFS; slaves must be able to reach it.
- With a reverse proxy, `base_url` from the master's configuration is broadcast as one of the download addresses.

## Security

- The sync communication code is a shared-secret membership gate, not transport encryption. UDP discovery, manifests, and file transfers still use plain HTTP on the LAN; the membership proof is sent as an HMAC-derived header/field, never as the code itself.
- The built-in default code is public. Change it on every node to restrict the group.
- The read-only status marker used by LAN-Servers remains public and contains no code, token, or password.
