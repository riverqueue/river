# frozen_string_literal: true

require "spec_helper"
require "riverqueue-sequel"
require_relative "result_saving_shared_examples"
require_relative "support/client_test_database"

# The driver gems run these examples with each adapter and database.
RSpec.describe "River result saving", database: :sqlite do
  around do |example|
    ClientTestDatabase.with_sequel(:sqlite) do |driver|
      @driver = driver
      example.run
    end
  end

  it_behaves_like "saving results"
end
