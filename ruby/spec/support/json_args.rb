# frozen_string_literal: true

# Encoded args of every JSON type, including values that are easily stored as a
# different one. Every River implementation tests the same list in the same
# order, so keep it matching the others.
JSON_ARGS = [
  '{"id":1}',
  "{}",
  '[1,"2"]',
  "[]",
  "3333",
  "1.5",
  '"hello"',
  '""',
  '"5"',
  '"[1]"',
  '"null"',
  '"<a> & \u2028"',
  "true",
  "false",
  "null",
  '{"a":[{"b":9007199254740993},null]}',
  "9007199254740993"
].freeze
