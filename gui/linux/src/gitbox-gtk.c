#include <gtk/gtk.h>

typedef struct {
  GtkWidget *window;
  GtkWidget *folder_entry;
  GtkWidget *backup_entry;
  GtkWidget *vault_window;
  GtkWidget *vault_list;
  GtkWidget *status_label;
  GtkWidget *summary_label;
  GtkWidget *repo_list;
  GtkWidget *dry_run_check;
  GtkWidget *lfs_check;
  GtkWidget *prune_check;
  GtkWidget *auto_sync_switch;
  GtkWidget *log_view;
  GtkTextBuffer *log_buffer;
  GHashTable *repo_rows;
  GDBusConnection *bus;
  guint tray_registration_id;
  gboolean tray_available;
  guint running_jobs;
} AppState;

typedef struct {
  GtkWidget *row;
  GtkWidget *repo_label;
  GtkWidget *status_label;
  GtkWidget *path_label;
} RepoRow;

typedef struct {
  AppState *state;
  GSubprocess *process;
  GDataInputStream *stdout_stream;
} Job;

static void repo_row_free(gpointer data) {
  RepoRow *row = data;
  g_free(row);
}

static void append_log(AppState *state, const char *text) {
  GtkTextIter end;
  gtk_text_buffer_get_end_iter(state->log_buffer, &end);
  gtk_text_buffer_insert(state->log_buffer, &end, text, -1);
  gtk_text_buffer_insert(state->log_buffer, &end, "\n", -1);
}

static void set_status(AppState *state, const char *text) {
  gtk_label_set_text(GTK_LABEL(state->status_label), text);
}

static void show_main_window(AppState *state) {
  gtk_window_present(GTK_WINDOW(state->window));
}

static void toggle_main_window(AppState *state) {
  if (gtk_widget_get_visible(state->window)) {
    gtk_widget_set_visible(state->window, FALSE);
  } else {
    show_main_window(state);
  }
}

static gboolean hide_main_window(GtkWindow *window, gpointer user_data) {
  (void)user_data;
  gtk_widget_set_visible(GTK_WIDGET(window), FALSE);
  return TRUE;
}

static const char *tray_xml =
    "<node>"
    "  <interface name='org.kde.StatusNotifierItem'>"
    "    <method name='ContextMenu'><arg name='x' type='i' direction='in'/><arg name='y' type='i' direction='in'/></method>"
    "    <method name='Activate'><arg name='x' type='i' direction='in'/><arg name='y' type='i' direction='in'/></method>"
    "    <method name='SecondaryActivate'><arg name='x' type='i' direction='in'/><arg name='y' type='i' direction='in'/></method>"
    "    <method name='Scroll'><arg name='delta' type='i' direction='in'/><arg name='orientation' type='s' direction='in'/></method>"
    "    <property name='Category' type='s' access='read'/>"
    "    <property name='Id' type='s' access='read'/>"
    "    <property name='Title' type='s' access='read'/>"
    "    <property name='Status' type='s' access='read'/>"
    "    <property name='WindowId' type='u' access='read'/>"
    "    <property name='IconName' type='s' access='read'/>"
    "    <property name='IconThemePath' type='s' access='read'/>"
    "    <property name='OverlayIconName' type='s' access='read'/>"
    "    <property name='AttentionIconName' type='s' access='read'/>"
    "    <property name='AttentionMovieName' type='s' access='read'/>"
    "    <property name='ToolTip' type='(sa(iiay)ss)' access='read'/>"
    "    <property name='ItemIsMenu' type='b' access='read'/>"
    "  </interface>"
    "</node>";

static void tray_method_call(GDBusConnection *connection,
                             const char *sender,
                             const char *object_path,
                             const char *interface_name,
                             const char *method_name,
                             GVariant *parameters,
                             GDBusMethodInvocation *invocation,
                             gpointer user_data) {
  (void)connection;
  (void)sender;
  (void)object_path;
  (void)interface_name;
  (void)parameters;
  AppState *state = user_data;

  if (g_strcmp0(method_name, "Activate") == 0 ||
      g_strcmp0(method_name, "SecondaryActivate") == 0 ||
      g_strcmp0(method_name, "ContextMenu") == 0) {
    toggle_main_window(state);
  }
  g_dbus_method_invocation_return_value(invocation, NULL);
}

static GVariant *tray_get_property(GDBusConnection *connection,
                                   const char *sender,
                                   const char *object_path,
                                   const char *interface_name,
                                   const char *property_name,
                                   GError **error,
                                   gpointer user_data) {
  (void)connection;
  (void)sender;
  (void)object_path;
  (void)interface_name;
  (void)error;
  (void)user_data;

  if (g_strcmp0(property_name, "Category") == 0) return g_variant_new_string("ApplicationStatus");
  if (g_strcmp0(property_name, "Id") == 0) return g_variant_new_string("gitbox");
  if (g_strcmp0(property_name, "Title") == 0) return g_variant_new_string("Gitbox");
  if (g_strcmp0(property_name, "Status") == 0) return g_variant_new_string("Active");
  if (g_strcmp0(property_name, "WindowId") == 0) return g_variant_new_uint32(0);
  if (g_strcmp0(property_name, "IconName") == 0) return g_variant_new_string("gitbox");
  if (g_strcmp0(property_name, "IconThemePath") == 0) return g_variant_new_string(GITBOX_ICON_THEME_PATH);
  if (g_strcmp0(property_name, "OverlayIconName") == 0) return g_variant_new_string("");
  if (g_strcmp0(property_name, "AttentionIconName") == 0) return g_variant_new_string("");
  if (g_strcmp0(property_name, "AttentionMovieName") == 0) return g_variant_new_string("");
  if (g_strcmp0(property_name, "ItemIsMenu") == 0) return g_variant_new_boolean(FALSE);
  if (g_strcmp0(property_name, "ToolTip") == 0) {
    GVariantBuilder pixmaps;
    g_variant_builder_init(&pixmaps, G_VARIANT_TYPE("a(iiay)"));
    return g_variant_new("(s@a(iiay)ss)", "gitbox", g_variant_builder_end(&pixmaps), "Gitbox", "Repository sync is running in the background");
  }
  return NULL;
}

static const GDBusInterfaceVTable tray_vtable = {
    tray_method_call,
    tray_get_property,
    NULL,
    {0}
};

static void register_tray(AppState *state) {
  GError *error = NULL;
  state->bus = g_bus_get_sync(G_BUS_TYPE_SESSION, NULL, &error);
  if (state->bus == NULL) {
    append_log(state, error ? error->message : "session bus unavailable");
    g_clear_error(&error);
    return;
  }

  GDBusNodeInfo *node = g_dbus_node_info_new_for_xml(tray_xml, &error);
  if (node == NULL) {
    append_log(state, error ? error->message : "failed to parse tray XML");
    g_clear_error(&error);
    return;
  }

  state->tray_registration_id = g_dbus_connection_register_object(
      state->bus,
      "/StatusNotifierItem",
      node->interfaces[0],
      &tray_vtable,
      state,
      NULL,
      &error);
  g_dbus_node_info_unref(node);

  if (state->tray_registration_id == 0) {
    append_log(state, error ? error->message : "failed to register tray object");
    g_clear_error(&error);
    return;
  }

  GVariant *reply = g_dbus_connection_call_sync(
      state->bus,
      "org.kde.StatusNotifierWatcher",
      "/StatusNotifierWatcher",
      "org.kde.StatusNotifierWatcher",
      "RegisterStatusNotifierItem",
      g_variant_new("(s)", "/StatusNotifierItem"),
      NULL,
      G_DBUS_CALL_FLAGS_NONE,
      1000,
      NULL,
      &error);
  if (reply == NULL) {
    append_log(state, error ? error->message : "status notifier watcher unavailable");
    g_clear_error(&error);
    return;
  }
  state->tray_available = TRUE;
  g_variant_unref(reply);
}

static char *json_field(const char *line, const char *field) {
  char *pattern = g_strdup_printf("\"%s\":\"", field);
  char *start = g_strstr_len(line, -1, pattern);
  g_free(pattern);
  if (start == NULL) {
    return NULL;
  }

  start = strchr(start, ':');
  if (start == NULL || start[1] != '"') {
    return NULL;
  }
  start += 2;

  GString *value = g_string_new(NULL);
  gboolean escaped = FALSE;
  for (const char *cursor = start; *cursor != '\0'; cursor++) {
    if (escaped) {
      switch (*cursor) {
      case 'n':
        g_string_append_c(value, '\n');
        break;
      case 'r':
        g_string_append_c(value, '\r');
        break;
      case 't':
        g_string_append_c(value, '\t');
        break;
      default:
        g_string_append_c(value, *cursor);
        break;
      }
      escaped = FALSE;
      continue;
    }

    if (*cursor == '\\') {
      escaped = TRUE;
      continue;
    }
    if (*cursor == '"') {
      return g_string_free(value, FALSE);
    }
    g_string_append_c(value, *cursor);
  }

  g_string_free(value, TRUE);
  return NULL;
}

static int json_int_field(const char *line, const char *field) {
  char *pattern = g_strdup_printf("\"%s\":", field);
  char *start = g_strstr_len(line, -1, pattern);
  g_free(pattern);
  if (start == NULL) {
    return 0;
  }
  start = strchr(start, ':');
  return start == NULL ? 0 : atoi(start + 1);
}

static const char *friendly_status(const char *status) {
  if (g_strcmp0(status, "up_to_date") == 0) return "Up to date";
  if (g_strcmp0(status, "fast_forwarding") == 0) return "Updating";
  if (g_strcmp0(status, "pulled") == 0) return "Updated";
  if (g_strcmp0(status, "fetching") == 0) return "Checking";
  if (g_strcmp0(status, "cloning") == 0) return "Cloning";
  if (g_strcmp0(status, "cloned") == 0) return "Cloned";
  if (g_strcmp0(status, "skipped") == 0) return "Skipped";
  if (g_strcmp0(status, "failed") == 0) return "Failed";
  if (g_strcmp0(status, "lfs_pulling") == 0) return "Pulling LFS";
  if (g_strcmp0(status, "lfs_pulled") == 0) return "LFS ready";
  if (g_strcmp0(status, "would_clone") == 0) return "Would clone";
  if (g_strcmp0(status, "would_sync") == 0) return "Would sync";
  if (g_strcmp0(status, "would_backup") == 0) return "Would back up";
  if (g_strcmp0(status, "backing_up") == 0) return "Backing up";
  if (g_strcmp0(status, "backed_up") == 0) return "Backed up";
  return status != NULL ? status : "Unknown";
}

static RepoRow *ensure_repo_row(AppState *state, const char *repo) {
  RepoRow *row = g_hash_table_lookup(state->repo_rows, repo);
  if (row != NULL) {
    return row;
  }

  row = g_new0(RepoRow, 1);
  row->row = gtk_list_box_row_new();
  GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 3);
  gtk_widget_set_margin_top(box, 8);
  gtk_widget_set_margin_bottom(box, 8);
  gtk_widget_set_margin_start(box, 10);
  gtk_widget_set_margin_end(box, 10);
  gtk_list_box_row_set_child(GTK_LIST_BOX_ROW(row->row), box);

  GtkWidget *top = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
  gtk_box_append(GTK_BOX(box), top);

  row->repo_label = gtk_label_new(repo);
  gtk_widget_set_hexpand(row->repo_label, TRUE);
  gtk_label_set_xalign(GTK_LABEL(row->repo_label), 0.0);
  gtk_box_append(GTK_BOX(top), row->repo_label);

  row->status_label = gtk_label_new("Queued");
  gtk_widget_add_css_class(row->status_label, "caption");
  gtk_box_append(GTK_BOX(top), row->status_label);

  row->path_label = gtk_label_new("");
  gtk_label_set_xalign(GTK_LABEL(row->path_label), 0.0);
  gtk_label_set_ellipsize(GTK_LABEL(row->path_label), PANGO_ELLIPSIZE_MIDDLE);
  gtk_widget_add_css_class(row->path_label, "dim-label");
  gtk_box_append(GTK_BOX(box), row->path_label);

  gtk_list_box_append(GTK_LIST_BOX(state->repo_list), row->row);
  g_hash_table_insert(state->repo_rows, g_strdup(repo), row);
  return row;
}

static void update_repo_event(AppState *state, const char *line) {
  char *repo = json_field(line, "repo");
  char *status = json_field(line, "status");
  char *path = json_field(line, "path");
  char *message = json_field(line, "message");

  if (repo != NULL) {
    RepoRow *row = ensure_repo_row(state, repo);
    gtk_label_set_text(GTK_LABEL(row->status_label), friendly_status(status));
    if (message != NULL && message[0] != '\0') {
      gtk_label_set_text(GTK_LABEL(row->path_label), message);
    } else if (path != NULL) {
      gtk_label_set_text(GTK_LABEL(row->path_label), path);
    }
  }

  g_free(repo);
  g_free(status);
  g_free(path);
  g_free(message);
}

static void update_summary_event(AppState *state, const char *line) {
  int cloned = json_int_field(line, "cloned");
  int pulled = json_int_field(line, "pulled");
  int up_to_date = json_int_field(line, "up_to_date");
  int skipped = json_int_field(line, "skipped");
  int failed = json_int_field(line, "failed");
  char *summary = g_strdup_printf(
      "Cloned %d   Updated %d   Up to date %d   Skipped %d   Failed %d",
      cloned, pulled, up_to_date, skipped, failed);
  gtk_label_set_text(GTK_LABEL(state->summary_label), summary);
  g_free(summary);
}

static void handle_process_line(AppState *state, const char *line) {
  if (g_str_has_prefix(line, "{\"event\":\"repo\"")) {
    update_repo_event(state, line);
  } else if (g_str_has_prefix(line, "{\"event\":\"summary\"")) {
    update_summary_event(state, line);
  }
  append_log(state, line);
}

static void job_free(Job *job) {
  g_clear_object(&job->stdout_stream);
  g_clear_object(&job->process);
  g_free(job);
}

static void on_job_wait_done(GObject *source, GAsyncResult *result, gpointer user_data) {
  Job *job = user_data;
  GError *error = NULL;
  gboolean ok = g_subprocess_wait_check_finish(G_SUBPROCESS(source), result, &error);

  if (ok) {
    append_log(job->state, "[done]");
  } else {
    append_log(job->state, error ? error->message : "command failed");
    g_clear_error(&error);
  }

  if (job->state->running_jobs > 0) {
    job->state->running_jobs--;
  }
  set_status(job->state, job->state->running_jobs == 0 ? "Idle" : "Running");
  job_free(job);
}

static void read_next_line(Job *job);

static char *read_process_line_finish(GDataInputStream *stream,
                                      GAsyncResult *result,
                                      gsize *length,
                                      GError **error) {
  char *raw = g_data_input_stream_read_line_finish(stream, result, length, error);
  if (raw == NULL) {
    return NULL;
  }
  // Git output and filenames need not be UTF-8. Keep draining the pipe even
  // when a line contains invalid bytes, otherwise the child can block forever
  // writing to a full pipe while the UI waits for it to exit.
  char *line = g_utf8_make_valid(raw, *length);
  g_free(raw);
  *length = strlen(line);
  return line;
}

static void on_line_read(GObject *source, GAsyncResult *result, gpointer user_data) {
  Job *job = user_data;
  GError *error = NULL;
  gsize length = 0;
  char *line = read_process_line_finish(
      G_DATA_INPUT_STREAM(source), result, &length, &error);

  if (error != NULL) {
    append_log(job->state, error->message);
    g_clear_error(&error);
    g_subprocess_wait_check_async(job->process, NULL, on_job_wait_done, job);
    return;
  }

  if (line == NULL) {
    g_subprocess_wait_check_async(job->process, NULL, on_job_wait_done, job);
    return;
  }

  handle_process_line(job->state, line);
  g_free(line);
  read_next_line(job);
}

static void read_next_line(Job *job) {
  g_data_input_stream_read_line_async(
      job->stdout_stream, G_PRIORITY_DEFAULT, NULL, on_line_read, job);
}

static void append_arg(GPtrArray *args, const char *value) {
  g_ptr_array_add(args, g_strdup(value));
}

static void append_bool_arg(GPtrArray *args, GtkWidget *check, const char *arg) {
  if (gtk_check_button_get_active(GTK_CHECK_BUTTON(check))) {
    append_arg(args, arg);
  }
}

static void run_gitbox(AppState *state, GPtrArray *args) {
  append_arg(args, NULL);

  GError *error = NULL;
  GSubprocess *process = g_subprocess_newv(
      (const char *const *)args->pdata,
      G_SUBPROCESS_FLAGS_STDOUT_PIPE | G_SUBPROCESS_FLAGS_STDERR_MERGE,
      &error);

  if (process == NULL) {
    append_log(state, error ? error->message : "failed to start gitbox");
    g_clear_error(&error);
    return;
  }

  GInputStream *stdout_pipe = g_subprocess_get_stdout_pipe(process);
  Job *job = g_new0(Job, 1);
  job->state = state;
  job->process = process;
  job->stdout_stream = g_data_input_stream_new(stdout_pipe);

  state->running_jobs++;
  set_status(state, "Running");
  read_next_line(job);
}

static const char *selected_folder(AppState *state) {
  const char *folder = gtk_editable_get_text(GTK_EDITABLE(state->folder_entry));
  return folder != NULL && folder[0] != '\0' ? folder : g_get_home_dir();
}

static void start_doctor(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  append_log(state, "$ gitbox doctor");

  GPtrArray *args = g_ptr_array_new_with_free_func(g_free);
  append_arg(args, "gitbox");
  append_arg(args, "doctor");
  append_bool_arg(args, state->lfs_check, "--lfs");
  run_gitbox(state, args);
  g_ptr_array_free(args, TRUE);
}

static void start_list(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  append_log(state, "$ gitbox list --json");

  GPtrArray *args = g_ptr_array_new_with_free_func(g_free);
  append_arg(args, "gitbox");
  append_arg(args, "list");
  append_arg(args, "--json");
  run_gitbox(state, args);
  g_ptr_array_free(args, TRUE);
}

static void start_sync(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  const char *folder = selected_folder(state);
  append_log(state, "$ gitbox sync <folder> --json");

  GPtrArray *args = g_ptr_array_new_with_free_func(g_free);
  append_arg(args, "gitbox");
  append_arg(args, "sync");
  append_arg(args, folder);
  append_arg(args, "--json");
  append_bool_arg(args, state->dry_run_check, "--dry-run");
  append_bool_arg(args, state->lfs_check, "--lfs");
  append_bool_arg(args, state->prune_check, "--prune-local");
  const char *backup = gtk_editable_get_text(GTK_EDITABLE(state->backup_entry));
  if (backup != NULL && backup[0] != '\0') {
    append_arg(args, "--backup-remote-template");
    append_arg(args, backup);
  }
  run_gitbox(state, args);
  g_ptr_array_free(args, TRUE);
}

static void auto_sync_changed(GObject *object, GParamSpec *pspec, gpointer user_data) {
  (void)pspec;
  AppState *state = user_data;
  gboolean enabled = gtk_switch_get_active(GTK_SWITCH(object));

  GPtrArray *args = g_ptr_array_new_with_free_func(g_free);
  append_arg(args, "gitbox");
  append_arg(args, "service");
  if (enabled) {
    append_arg(args, "install");
    append_arg(args, selected_folder(state));
    append_bool_arg(args, state->lfs_check, "--lfs");
    append_bool_arg(args, state->prune_check, "--prune-local");
    const char *backup = gtk_editable_get_text(GTK_EDITABLE(state->backup_entry));
    if (backup != NULL && backup[0] != '\0') {
      append_arg(args, "--backup-remote-template");
      append_arg(args, backup);
    }
    append_log(state, "$ gitbox service install <folder>");
    set_status(state, "Installing background sync");
  } else {
    append_arg(args, "remove");
    append_log(state, "$ gitbox service remove");
    set_status(state, "Removing background sync");
  }
  run_gitbox(state, args);
  g_ptr_array_free(args, TRUE);
}

static void clear_repos(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  GtkWidget *child = gtk_widget_get_first_child(state->repo_list);
  while (child != NULL) {
    GtkWidget *next = gtk_widget_get_next_sibling(child);
    gtk_list_box_remove(GTK_LIST_BOX(state->repo_list), child);
    child = next;
  }
  g_hash_table_remove_all(state->repo_rows);
  gtk_label_set_text(GTK_LABEL(state->summary_label), "No sync has run yet");
  gtk_text_buffer_set_text(state->log_buffer, "", -1);
}

static void on_folder_selected(GObject *source, GAsyncResult *result, gpointer user_data) {
  AppState *state = user_data;
  GError *error = NULL;
  GFile *folder = gtk_file_dialog_select_folder_finish(GTK_FILE_DIALOG(source), result, &error);

  if (folder == NULL) {
    g_clear_error(&error);
    return;
  }

  char *path = g_file_get_path(folder);
  if (path != NULL) {
    gtk_editable_set_text(GTK_EDITABLE(state->folder_entry), path);
  }
  g_free(path);
  g_object_unref(folder);
}

static void choose_folder(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  GtkFileDialog *dialog = gtk_file_dialog_new();
  gtk_file_dialog_set_title(dialog, "Choose Gitbox Folder");
  gtk_file_dialog_select_folder(dialog, GTK_WINDOW(state->window), NULL, on_folder_selected, state);
  g_object_unref(dialog);
}

static GtkWidget *make_button(const char *label, GCallback callback, AppState *state) {
  GtkWidget *button = gtk_button_new_with_label(label);
  g_signal_connect(button, "clicked", callback, state);
  return button;
}

static char *gitbox_capture(const char *command) {
  char *stdout_text = NULL;
  char *stderr_text = NULL;
  GError *error = NULL;
  int status = 0;
  gboolean ok = g_spawn_command_line_sync(command, &stdout_text, &stderr_text, &status, &error);
  if (!ok) {
    char *message = g_strdup(error ? error->message : "command failed");
    g_clear_error(&error);
    g_free(stdout_text);
    g_free(stderr_text);
    return message;
  }
  if (status != 0 && stderr_text != NULL && stderr_text[0] != '\0') {
    g_free(stdout_text);
    return stderr_text;
  }
  g_free(stderr_text);
  return stdout_text != NULL ? stdout_text : g_strdup("");
}

static void refresh_vault(AppState *state) {
  if (state->vault_list == NULL) {
    return;
  }
  char *output = gitbox_capture("gitbox credential list");
  if (output[0] == '\0') {
    gtk_label_set_text(GTK_LABEL(state->vault_list), "No credentials stored");
    g_free(output);
    return;
  }

  GString *grouped = g_string_new(NULL);
  char **lines = g_strsplit(output, "\n", -1);
  char *current_group = NULL;
  for (guint i = 0; lines[i] != NULL; i++) {
    if (lines[i][0] == '\0') {
      continue;
    }
    char **parts = g_strsplit(lines[i], ".", 2);
    const char *group = parts[0] != NULL ? parts[0] : "other";
    const char *name = parts[1] != NULL ? parts[1] : lines[i];
    if (g_strcmp0(current_group, group) != 0) {
      if (grouped->len > 0) {
        g_string_append_c(grouped, '\n');
      }
      g_string_append_printf(grouped, "%s\n", group);
      g_free(current_group);
      current_group = g_strdup(group);
    }
    g_string_append_printf(grouped, "  %s\n", name);
    g_strfreev(parts);
  }
  gtk_label_set_text(GTK_LABEL(state->vault_list), grouped->str);
  g_free(current_group);
  g_strfreev(lines);
  g_string_free(grouped, TRUE);
  g_free(output);
}

static void import_credentials_clicked(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  char *output = gitbox_capture("gitbox credential import");
  append_log(state, output);
  g_free(output);
  refresh_vault(state);
}

static void refresh_credentials_clicked(GtkButton *button, gpointer user_data) {
  (void)button;
  refresh_vault(user_data);
}

static void ensure_vault_window(AppState *state) {
  if (state->vault_window != NULL) {
    return;
  }

  state->vault_window = gtk_window_new();
  // The state retains the window and label pointers for later vault opens.
  gtk_window_set_hide_on_close(GTK_WINDOW(state->vault_window), TRUE);
  gtk_window_set_title(GTK_WINDOW(state->vault_window), "Gitbox Credentials");
  gtk_window_set_default_size(GTK_WINDOW(state->vault_window), 520, 420);
  gtk_window_set_transient_for(GTK_WINDOW(state->vault_window), GTK_WINDOW(state->window));

  GtkWidget *root = gtk_box_new(GTK_ORIENTATION_VERTICAL, 12);
  gtk_widget_set_margin_top(root, 12);
  gtk_widget_set_margin_bottom(root, 12);
  gtk_widget_set_margin_start(root, 12);
  gtk_widget_set_margin_end(root, 12);
  gtk_window_set_child(GTK_WINDOW(state->vault_window), root);

  GtkWidget *actions = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
  gtk_box_append(GTK_BOX(root), actions);
  gtk_box_append(GTK_BOX(actions), make_button("Import Detected", G_CALLBACK(import_credentials_clicked), state));
  gtk_box_append(GTK_BOX(actions), make_button("Refresh", G_CALLBACK(refresh_credentials_clicked), state));

  GtkWidget *scroller = gtk_scrolled_window_new();
  gtk_widget_set_vexpand(scroller, TRUE);
  gtk_box_append(GTK_BOX(root), scroller);
  state->vault_list = gtk_label_new("");
  gtk_label_set_xalign(GTK_LABEL(state->vault_list), 0.0);
  gtk_label_set_yalign(GTK_LABEL(state->vault_list), 0.0);
  gtk_widget_add_css_class(state->vault_list, "monospace");
  gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroller), state->vault_list);
}

static void open_vault(GtkButton *button, gpointer user_data) {
  (void)button;
  AppState *state = user_data;
  ensure_vault_window(state);
  refresh_vault(state);
  gtk_window_present(GTK_WINDOW(state->vault_window));
}

static void activate(GtkApplication *app, gpointer user_data) {
  (void)user_data;
  AppState *state = g_object_get_data(G_OBJECT(app), "gitbox-state");
  if (state != NULL) {
    show_main_window(state);
    return;
  }
  state = g_new0(AppState, 1);
  g_object_set_data(G_OBJECT(app), "gitbox-state", state);
  state->repo_rows = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, repo_row_free);

  state->window = gtk_application_window_new(app);
  gtk_window_set_title(GTK_WINDOW(state->window), "Gitbox");
  gtk_window_set_default_size(GTK_WINDOW(state->window), 1040, 720);
  gtk_window_set_icon_name(GTK_WINDOW(state->window), "gitbox");
  g_signal_connect(state->window, "close-request", G_CALLBACK(hide_main_window), state);

  GtkIconTheme *theme = gtk_icon_theme_get_for_display(gdk_display_get_default());
  gtk_icon_theme_add_search_path(theme, GITBOX_ICON_THEME_PATH);

  GtkWidget *header = gtk_header_bar_new();
  gtk_window_set_titlebar(GTK_WINDOW(state->window), header);

  GtkWidget *doctor_button = make_button("Check", G_CALLBACK(start_doctor), state);
  GtkWidget *list_button = make_button("Refresh", G_CALLBACK(start_list), state);
  GtkWidget *sync_button = make_button("Sync Now", G_CALLBACK(start_sync), state);
  gtk_header_bar_pack_start(GTK_HEADER_BAR(header), doctor_button);
  gtk_header_bar_pack_start(GTK_HEADER_BAR(header), list_button);
  gtk_header_bar_pack_start(GTK_HEADER_BAR(header), sync_button);

  GtkWidget *clear_button = make_button("Clear", G_CALLBACK(clear_repos), state);
  gtk_header_bar_pack_end(GTK_HEADER_BAR(header), clear_button);
  GtkWidget *vault_button = make_button("Vault", G_CALLBACK(open_vault), state);
  gtk_header_bar_pack_end(GTK_HEADER_BAR(header), vault_button);

  GtkWidget *root = gtk_box_new(GTK_ORIENTATION_VERTICAL, 12);
  gtk_widget_set_margin_top(root, 12);
  gtk_widget_set_margin_bottom(root, 12);
  gtk_widget_set_margin_start(root, 12);
  gtk_widget_set_margin_end(root, 12);
  gtk_window_set_child(GTK_WINDOW(state->window), root);

  GtkWidget *folder_row = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
  gtk_box_append(GTK_BOX(root), folder_row);

  GtkWidget *folder_label = gtk_label_new("Folder");
  gtk_widget_add_css_class(folder_label, "dim-label");
  gtk_box_append(GTK_BOX(folder_row), folder_label);

  state->folder_entry = gtk_entry_new();
  gtk_editable_set_text(GTK_EDITABLE(state->folder_entry), g_get_home_dir());
  gtk_widget_set_hexpand(state->folder_entry, TRUE);
  gtk_box_append(GTK_BOX(folder_row), state->folder_entry);

  GtkWidget *folder_button = make_button("Choose", G_CALLBACK(choose_folder), state);
  gtk_box_append(GTK_BOX(folder_row), folder_button);

  GtkWidget *backup_row = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
  gtk_box_append(GTK_BOX(root), backup_row);

  GtkWidget *backup_label = gtk_label_new("Backup");
  gtk_widget_add_css_class(backup_label, "dim-label");
  gtk_box_append(GTK_BOX(backup_row), backup_label);

  state->backup_entry = gtk_entry_new();
  gtk_entry_set_placeholder_text(
      GTK_ENTRY(state->backup_entry),
      "git@gitlab.com:backup/{repo}.git or ssh://git.example/{full_name}.git");
  gtk_widget_set_hexpand(state->backup_entry, TRUE);
  gtk_box_append(GTK_BOX(backup_row), state->backup_entry);

  GtkWidget *options = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 12);
  gtk_box_append(GTK_BOX(root), options);

  state->dry_run_check = gtk_check_button_new_with_label("Dry run");
  state->lfs_check = gtk_check_button_new_with_label("LFS");
  state->prune_check = gtk_check_button_new_with_label("Prune report");
  gtk_box_append(GTK_BOX(options), state->dry_run_check);
  gtk_box_append(GTK_BOX(options), state->lfs_check);
  gtk_box_append(GTK_BOX(options), state->prune_check);

  GtkWidget *auto_label = gtk_label_new("Install background sync service");
  gtk_widget_add_css_class(auto_label, "dim-label");
  gtk_box_append(GTK_BOX(options), auto_label);
  state->auto_sync_switch = gtk_switch_new();
  gtk_widget_set_valign(state->auto_sync_switch, GTK_ALIGN_CENTER);
  g_signal_connect(state->auto_sync_switch, "notify::active", G_CALLBACK(auto_sync_changed), state);
  gtk_box_append(GTK_BOX(options), state->auto_sync_switch);

  GtkWidget *summary_row = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 12);
  gtk_box_append(GTK_BOX(root), summary_row);

  state->status_label = gtk_label_new("Idle");
  gtk_widget_add_css_class(state->status_label, "heading");
  gtk_widget_set_halign(state->status_label, GTK_ALIGN_START);
  gtk_box_append(GTK_BOX(summary_row), state->status_label);

  state->summary_label = gtk_label_new("No sync has run yet");
  gtk_label_set_xalign(GTK_LABEL(state->summary_label), 0.0);
  gtk_widget_set_hexpand(state->summary_label, TRUE);
  gtk_widget_add_css_class(state->summary_label, "dim-label");
  gtk_box_append(GTK_BOX(summary_row), state->summary_label);

  GtkWidget *scroller = gtk_scrolled_window_new();
  gtk_widget_set_vexpand(scroller, TRUE);
  gtk_box_append(GTK_BOX(root), scroller);

  state->repo_list = gtk_list_box_new();
  gtk_list_box_set_selection_mode(GTK_LIST_BOX(state->repo_list), GTK_SELECTION_NONE);
  gtk_widget_add_css_class(state->repo_list, "boxed-list");
  gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroller), state->repo_list);

  GtkWidget *details = gtk_expander_new("Activity Log");
  gtk_box_append(GTK_BOX(root), details);

  GtkWidget *log_scroller = gtk_scrolled_window_new();
  gtk_widget_set_size_request(log_scroller, -1, 160);
  gtk_expander_set_child(GTK_EXPANDER(details), log_scroller);

  state->log_view = gtk_text_view_new();
  gtk_text_view_set_monospace(GTK_TEXT_VIEW(state->log_view), TRUE);
  gtk_text_view_set_editable(GTK_TEXT_VIEW(state->log_view), FALSE);
  state->log_buffer = gtk_text_view_get_buffer(GTK_TEXT_VIEW(state->log_view));
  gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(log_scroller), state->log_view);

  register_tray(state);
  if (state->tray_available) {
    gtk_widget_set_visible(state->window, FALSE);
  } else {
    gtk_window_present(GTK_WINDOW(state->window));
  }
}

int main(int argc, char **argv) {
  GtkApplication *app = gtk_application_new("dev.gitbox.Gitbox", G_APPLICATION_DEFAULT_FLAGS);
  g_signal_connect(app, "activate", G_CALLBACK(activate), NULL);
  int status = g_application_run(G_APPLICATION(app), argc, argv);
  g_object_unref(app);
  return status;
}
