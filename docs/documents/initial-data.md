# Initial Data

Functions in `StoreOptions.initial_data` fill a database with what every installation needs. They are called with the store, and must not mind
data that is already there:

snippet: sample_initial_data

`populate_initial_data()` calls them when you ask for it, for example when the application starts. In tests, `reset_all_data()` deletes all
documents and events before:

snippet: sample_reset_all_data
