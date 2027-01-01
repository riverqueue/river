# frozen_string_literal: true

require "spec_helper"
require "riverqueue-activerecord"
require "riverqueue-sequel"
require_relative "result_saving_shared_examples"
require_relative "support/client_test_database"

%i[active_record sequel].each do |adapter|
  %i[postgres sqlite].each do |database|
    RSpec.describe "River result saving #{adapter} with #{database}", database: database do
      around do |example|
        ClientTestDatabase.public_send(:"with_#{adapter}", database) do |driver|
          @driver = driver
          example.run
        end
      end

      it_behaves_like "saving results"
    end
  end
end
