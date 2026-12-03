"""Extra sql inputs for the characterization tests,
on top of every .sql fixture under tests/."""

EDGE_CASES = {
    "magic_comment_between_name_and_schema": """\
CREATE TABLE IF NOT EXISTS my_db.tbl
-- spetlr.Configurator key: MyMidTable
(
  a int
)
USING DELTA;
""",
    "semicolons_in_strings_and_comments": """\
-- spetlr.Configurator key: MySemiTable
CREATE TABLE my_db.semi
(
  a string COMMENT "semi; colon",
  /* block; comment */
  b int -- line; comment
)
COMMENT 'it\\'s; fine'
LOCATION "/Volumes/cat/sch/vol/semi;path";

SELECT 'a;b', "c;d" /* ; */;
""",
    "escaped_braces": """\
-- spetlr.Configurator key: MyBraceTable
CREATE TABLE my_db{ID}.braces
(
  a string COMMENT "json {{like}} this"
)
COMMENT "{{not_a_placeholder}}";

SELECT '{{x}}' AS lit;
""",
    "backtick_names": """\
-- spetlr.Configurator key: MyTickTable
CREATE TABLE `my_db`.`tick tbl`
(
  `a col` int,
  `b` string
);

-- spetlr.Configurator key: MyTickDb
CREATE SCHEMA IF NOT EXISTS `tick_db{ID}`;
""",
    "nested_struct_with_comments": """\
-- spetlr.Configurator key: MyNestedTable
CREATE TABLE my_db.nested
(
  id bigint NOT NULL COMMENT "the id",
  cplx struct< -- why
    someId:string,
    details:struct/* really */<id:string>,
    blabla : array< int >
  >,
  m map<int, struct<x: decimal(10,2)>>
)
USING DELTA
PARTITIONED BY (id);
""",
    "empty_file": "",
    "only_comments": """\
-- just a comment
/* and a block
   comment */
""",
    "unterminated_string": """\
-- spetlr.Configurator key: MyBrokenTable
CREATE TABLE my_db.broken
(
  a int
)
COMMENT "never closed;
""",
}
