# frozen_string_literal: true

require_relative "test_helper"

class TestErrors < Minitest::Test
  def setup
    @db = Stoolap::Database.open(":memory:")
    @db.exec("DROP TABLE IF EXISTS err")
    @db.exec("CREATE TABLE err (id INTEGER PRIMARY KEY, v INTEGER, n TEXT NOT NULL)")
    @db.execute("INSERT INTO err VALUES ($1, $2, $3)", [1, 0, "x"])
  end

  def teardown
    @db.exec("DROP TABLE IF EXISTS err")
  end

  def test_write_conflict_is_retryable
    t1 = @db.begin_transaction
    t2 = @db.begin_transaction
    t1.execute("UPDATE err SET v = 1 WHERE id = 1")
    err = assert_raises(Stoolap::Error) { t2.execute("UPDATE err SET v = 2 WHERE id = 1") }
    assert_equal :write_conflict, err.kind
    assert err.retryable?
    assert_match(/write conflict/, err.message)
  ensure
    t1&.rollback
    t2&.rollback
  end

  def test_not_null_constraint_kind
    err = assert_raises(Stoolap::Error) { @db.execute("INSERT INTO err VALUES ($1, $2, $3)", [2, 0, nil]) }
    assert_equal :not_null_constraint, err.kind
    refute err.retryable?
  end

  def test_primary_key_violation_at_commit_kind
    tx = @db.begin_transaction
    tx.execute("INSERT INTO err VALUES ($1, $2, $3)", [5, 0, "y"])
    @db.execute("INSERT INTO err VALUES ($1, $2, $3)", [5, 0, "z"])
    err = assert_raises(Stoolap::Error) { tx.commit }
    assert_equal :primary_key_constraint, err.kind
    refute err.retryable?
  end

  def test_parse_error_kind
    err = assert_raises(Stoolap::Error) { @db.query("SELEC 1") }
    assert_equal :parse, err.kind
    refute err.retryable?
  end

  def test_driver_error_has_no_kind
    err = assert_raises(Stoolap::Error) do
      @db.execute_batch("INSERT INTO err VALUES (:id, 0, 'a')", [{ id: 3 }])
    end
    assert_nil err.kind
    refute err.retryable?
  end

  def test_extra_positional_parameter_is_an_error
    err = assert_raises(Stoolap::Error) { @db.query("SELECT $1 AS a", [1, 2]) }
    assert_equal :invalid_argument, err.kind
    assert_match(/statement takes 1 parameters but 2 were given/, err.message)
  end
end
