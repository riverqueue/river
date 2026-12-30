package com.riverqueue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Internal query catalog; runtime SQL lives beside the migration resources. */
final class Sql {
  // Comments and string literals are matched first so that parameter names inside them are ignored.
  private static final Pattern PARAMETER =
      Pattern.compile("--[^\\n]*|/\\*(?s:.*?)\\*/|'(?:[^']|'')*'|@([a-z][a-z0-9_]*)");

  // String literals and quoted identifiers are matched first, which leaves comment markers inside
  // them alone.
  private static final Pattern COMMENT =
      Pattern.compile("('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")|\\s*+--[^\\n]*|/\\*(?s:.*?)\\*/");

  private static final Map<Database.Dialect, Map<String, String>> QUERIES =
      Map.of(
          Database.Dialect.POSTGRES,
          load("postgres.sql"),
          Database.Dialect.SQLITE,
          load("sqlite.sql"));

  private Sql() {}

  static PreparedStatement prepare(Connection connection, String sql, Object... params)
      throws SQLException {
    var statement = connection.prepareStatement(sql);
    try {
      for (int i = 0; i < params.length; i++)
        if (params[i] instanceof PostgresArray array)
          statement.setArray(i + 1, connection.createArrayOf(array.type(), array.values()));
        else statement.setObject(i + 1, params[i]);
      return statement;
    } catch (SQLException e) {
      statement.close();
      throw e;
    }
  }

  /**
   * Prepares a query whose parameters are named {@code @like_this}, as in Go's queries. JDBC only
   * has positional parameters, so a name used more than once is bound at each of its positions.
   * Parameters the query doesn't use are ignored, because the dialects' versions of a query can
   * need different ones.
   */
  static PreparedStatement prepareNamed(Connection connection, String sql, Param... params)
      throws SQLException {
    var values = new HashMap<String, Object>();
    for (var param : params) values.put(param.name(), param.value());
    var positional = new ArrayList<Object>();
    String text =
        PARAMETER
            .matcher(sql)
            .replaceAll(
                match -> {
                  String name = match.group(1);
                  if (name == null) return Matcher.quoteReplacement(match.group());
                  if (!values.containsKey(name))
                    throw new IllegalArgumentException("Missing query parameter: " + name);
                  positional.add(values.get(name));
                  return "?";
                });
    return prepare(connection, text, positional.toArray());
  }

  static Param param(String name, Object value) {
    return new Param(name, value);
  }

  record Param(String name, Object value) {}

  /** A parameter bound as a native array. Use {@link Database#array} to support both dialects. */
  record PostgresArray(String type, Object[] values) {}

  static String query(Database database, String name) {
    String query = QUERIES.get(database.dialect()).get(name);
    if (query == null) throw new IllegalArgumentException("Unknown query: " + name);
    return query
        .replace("{schema}", database.prefix())
        .replace("{schema_name}", database.schema())
        .replace("{columns}", QUERIES.get(database.dialect()).get("columns"))
        .replace(
            "{metadata_merge}", QUERIES.get(database.dialect()).getOrDefault("metadata_merge", ""));
  }

  static String resource(String path) {
    try (var stream = Sql.class.getResourceAsStream(path)) {
      if (stream == null) throw new IllegalArgumentException("Missing SQL resource: " + path);
      return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  static Map<String, String> load(String name) {
    return parse(resource(name));
  }

  /** Splits a catalog into its named queries, without the comments that are for developers. */
  static Map<String, String> parse(String catalog) {
    var result = new HashMap<String, String>();
    var sections = catalog.split("(?m)^-- name: ");
    // The first section is what's above the first query.
    for (String section : List.of(sections).subList(1, sections.length)) {
      int newline = section.indexOf('\n');
      if (newline > 0)
        result.put(
            section.substring(0, newline).trim(),
            withoutComments(section.substring(newline + 1)).strip());
    }
    return Map.copyOf(result);
  }

  private static String withoutComments(String sql) {
    return COMMENT
        .matcher(sql)
        .replaceAll(
            match -> {
              if (match.group(1) != null) return Matcher.quoteReplacement(match.group());
              // Like a space, a block comment separates what's on either side of it.
              return match.group().startsWith("/*") ? " " : "";
            });
  }
}
