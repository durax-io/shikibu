# frozen_string_literal: true

# Wait until the database accepts a real connection. A ready line in the
# container log is not enough: the postgres and mysql images log it twice,
# once for the temporary server their init scripts use (which does not
# listen on TCP) and once for the real one.
def wait_for_database(url, timeout: 120)
  deadline = Time.now + timeout
  begin
    Sequel.connect(url, &:test_connection)
  rescue Sequel::DatabaseConnectionError
    raise if Time.now > deadline

    sleep 1
    retry
  end
end
