# Gitbox GTK

Native Linux GTK4 shell for Gitbox.

This app is intentionally thin. It runs the installed `gitbox` CLI and reads
its stdout, including `sync --json` event lines. The sync engine stays in the
CLI/core instead of being reimplemented in the GUI.

The app registers a StatusNotifierItem tray/status icon when the desktop
provides a watcher. Clicking the tray icon toggles the main window. Closing the
window hides it instead of quitting. If no tray watcher is available, the app
falls back to showing the window on launch. Launching it again shows the
existing window. The credential vault can also be closed and reopened safely.

## Build

```sh
meson setup builddir gui/linux
meson compile -C builddir
```

## Test

```sh
meson test -C builddir --print-errorlogs
```

Process-output tests run without a display. Window lifecycle tests require a
GTK display and are skipped when one is unavailable. They can run on an
isolated GTK4 Broadway display or under Xvfb; use `dbus-run-session --` before
the test command to isolate its session bus. Tests do not invoke the installed
Gitbox CLI or access credentials.

## Run

```sh
./builddir/gitbox-gtk
```

The app expects `gitbox` to be available on `PATH`.

## Current Scope

- Choose a sync folder.
- Configure a backup remote template for GitLab/Gitea/SSH mirror pushes.
- Install or remove a user `systemd` background sync timer.
- Browse grouped credential names and import detected tokens/SSH keys.
- Register a tray/status icon and launch hidden when the desktop supports it.
- Run `gitbox doctor`.
- Run `gitbox list --json`.
- Run `gitbox sync <folder> --json`.
- Toggle dry-run, Git LFS, and prune reporting.
- Keep the folder synced every 5 minutes through a background service.
- Show repository statuses in a native list and keep raw activity in a log view.

This is the first native shell. macOS and Windows should follow the same thin
process-backend model.
