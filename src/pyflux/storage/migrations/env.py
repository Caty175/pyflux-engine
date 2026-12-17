from alembic import context

connection = context.config.attributes["connection"]
context.configure(
    connection=connection, version_table_schema=connection.dialect.default_schema_name
)
with context.begin_transaction():
    context.run_migrations()
