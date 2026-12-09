project('gitbox-gtk', 'c',
  version: '0.1.0',
  default_options: ['warning_level=2', 'c_std=c11'])

gtk = dependency('gtk4', version: '>=4.10')

icon_theme_path = meson.current_source_dir() / 'assets' / 'icons'

executable('gitbox-gtk',
  'src/gitbox-gtk.c',
  c_args: ['-DGITBOX_ICON_THEME_PATH="@0@"'.format(icon_theme_path)],
  dependencies: [gtk],
  install: true)

gui_tests = executable('test-gitbox-gtk',
  'tests/test-gitbox-gtk.c',
  c_args: ['-DGITBOX_ICON_THEME_PATH="@0@"'.format(icon_theme_path)],
  dependencies: [gtk])
test('gitbox-gtk', gui_tests, timeout: 30,
  env: ['GTK_A11Y=none', 'GIO_USE_VFS=local'])
