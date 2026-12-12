# Gitbox desktop on Linux

The `gitbox-gtk` executable runs the Gitbox CLI and displays its output. The RustV application uses the full Linux SDK for its widgets, display server and tray. Install `gitbox` and `gitbox-gtk` in the same directory to use the matching CLI.

## Build and launch

Use the [pinned RustV 0.0.2-dev full SDK](../../README.md#build-and-install) on x86-64 GNU/Linux. From the repository root, run

```sh
export RUSTV_SDK=/absolute/path/to/RustV-SDK
make check-sdk gitbox gitbox-gtk
./build/gitbox-gtk --session "$PWD/gitbox-display"
```

The application prints the path of its owner-only `display.sock`. Open that Unix socket with a TigerVNC-compatible viewer. The tray initially shows Gitbox and Quit. Click Gitbox to show the main window. Closing the window returns to the tray and lets running jobs continue. Starting `gitbox-gtk` again shows the existing window and prints the same endpoint. Use Quit in the tray or run `gitbox-gtk --quit` to end the session.

With no arguments, the SDK creates the display under `$XDG_RUNTIME_DIR/gitbox-desktop/display`. The fallback locations are `$XDG_CACHE_HOME/gitbox/desktop/display` and `$HOME/.cache/gitbox/desktop/display`. The virtual display and the session’s StatusNotifierItem bus listen on local Unix sockets in the display directory. The SDK supplies the private D-Bus daemon and watcher. A host desktop panel connects to its own session bus by default.

## Controls

- **Check** runs `gitbox doctor` and includes `--lfs` when the LFS option is selected.
- **Refresh** runs `gitbox list --json`. **Sync Now** runs `gitbox sync` for the selected folder with the selected dry run, LFS, prune and backup options. Gitbox displays repository updates, paths or messages, and summary counts while jobs run. Expand **Activity Log** for command output.
- **Install background sync service** installs or removes the Gitbox timer through the CLI.
- **Vault** groups stored credential names by prefix. **Import Detected** invokes `gitbox credential import` and refreshes the list. Credential values stay out of the activity log. The vault can be closed and reopened during the same session.

## Capture and direct display

`gitbox-gtk --snapshot gitbox.png` renders the main window to a PNG. On a dedicated Linux seat, select device paths with `gitbox-gtk --framebuffer /dev/fb0 --keyboard /dev/input/eventN --pointer /dev/input/eventM`. Hardware validation requires an accessible framebuffer and input devices. The desktop integration test exercises the private virtual display.

## Test

```sh
python3 tests/gitbox_gui.py build/gitbox-gtk "$RUSTV_SDK"
```

The test drives the virtual display over RFB and the tray over D-Bus using `gdbus` as an independent client. It checks activation across processes, vault reopening and name refresh, service controls, command streams containing invalid UTF-8 and embedded NULs, and orderly shutdown. Its CLI fixture uses a disposable home and synthetic names.
