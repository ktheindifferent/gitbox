#define main gitbox_gui_main
#include "../src/gitbox-gtk.c"
#undef main

typedef struct {
  GMainLoop *loop;
  char *line;
  gsize length;
  GError *error;
} LineResult;

static void line_ready(GObject *source, GAsyncResult *result, gpointer user_data) {
  LineResult *read = user_data;
  read->line = read_process_line_finish(G_DATA_INPUT_STREAM(source), result,
                                        &read->length, &read->error);
  g_main_loop_quit(read->loop);
}

static char *read_test_line(GDataInputStream *stream) {
  LineResult read = {.loop = g_main_loop_new(NULL, FALSE)};
  g_data_input_stream_read_line_async(stream, G_PRIORITY_DEFAULT, NULL,
                                      line_ready, &read);
  g_main_loop_run(read.loop);
  g_main_loop_unref(read.loop);
  g_assert_no_error(read.error);
  if (read.line != NULL) {
    g_assert_true(g_utf8_validate(read.line, read.length, NULL));
    g_assert_cmpuint(strlen(read.line), ==, read.length);
  }
  return read.line;
}

static void check_process_lines(const char *bytes, gsize size, const char *expected) {
  GInputStream *input = g_memory_input_stream_new_from_data(bytes, size, NULL);
  GDataInputStream *stream = g_data_input_stream_new(input);
  char *line = read_test_line(stream);
  g_assert_cmpstr(line, ==, expected);
  g_free(line);
  line = read_test_line(stream);
  g_assert_cmpstr(line, ==, "next line");
  g_free(line);
  g_assert_null(read_test_line(stream));
  g_object_unref(stream);
  g_object_unref(input);
}

static void invalid_utf8_keeps_draining_output(void) {
  const char output[] = "bad \xff output\nnext line\n";
  check_process_lines(output, sizeof(output) - 1, "bad \xef\xbf\xbd output");
}

static void embedded_nuls_do_not_hide_output(void) {
  const char output[] = "before\0after\nnext line\n";
  check_process_lines(output, sizeof(output) - 1, "before\xef\xbf\xbd" "after");
}

static void valid_unicode_output_is_preserved(void) {
  const char output[] = "caf\xc3\xa9\nnext line\n";
  check_process_lines(output, sizeof(output) - 1, "caf\xc3\xa9");
}

static void vault_close_preserves_reusable_widgets(void) {
  if (!gtk_init_check()) {
    g_test_skip("GTK display not available");
    return;
  }
  AppState state = {.window = gtk_window_new()};
  ensure_vault_window(&state);
  GtkWidget *vault = state.vault_window;
  GtkWidget *list = state.vault_list;
  gpointer live_vault = vault;
  g_object_add_weak_pointer(G_OBJECT(vault), &live_vault);
  gtk_widget_realize(vault);
  gtk_window_close(GTK_WINDOW(vault));
  g_assert_nonnull(live_vault);
  ensure_vault_window(&state);
  g_assert_true(state.vault_window == vault);
  g_assert_true(state.vault_list == list);
  g_assert_true(GTK_IS_LABEL(state.vault_list));
  g_object_remove_weak_pointer(G_OBJECT(vault), &live_vault);
  gtk_window_destroy(GTK_WINDOW(vault));
  gtk_window_destroy(GTK_WINDOW(state.window));
}

static void activation_reuses_existing_state(void) {
  if (!gtk_init_check()) {
    g_test_skip("GTK display not available");
    return;
  }
  GtkApplication *app = gtk_application_new("dev.gitbox.GuiTests",
                                           G_APPLICATION_NON_UNIQUE);
  GError *error = NULL;
  g_assert_true(g_application_register(G_APPLICATION(app), NULL, &error));
  g_assert_no_error(error);
  AppState state = {.window = gtk_application_window_new(app)};
  g_object_set_data(G_OBJECT(app), "gitbox-state", &state);
  activate(app, NULL);
  g_assert_cmpuint(g_list_length(gtk_application_get_windows(app)), ==, 1);
  g_assert_true(g_object_get_data(G_OBJECT(app), "gitbox-state") == &state);
  g_assert_true(gtk_widget_get_visible(state.window));
  gtk_window_destroy(GTK_WINDOW(state.window));
  g_object_unref(app);
}

int main(int argc, char **argv) {
  g_test_init(&argc, &argv, NULL);
  g_test_add_func("/gitbox/process/invalid-utf8", invalid_utf8_keeps_draining_output);
  g_test_add_func("/gitbox/process/embedded-nuls", embedded_nuls_do_not_hide_output);
  g_test_add_func("/gitbox/process/unicode", valid_unicode_output_is_preserved);
  g_test_add_func("/gitbox/windows/vault-close", vault_close_preserves_reusable_widgets);
  g_test_add_func("/gitbox/windows/reactivate", activation_reuses_existing_state);
  return g_test_run();
}
