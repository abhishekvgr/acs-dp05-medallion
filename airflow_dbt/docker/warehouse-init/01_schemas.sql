-- Runs once, on first start of the warehouse container.
-- Schemas map 1:1 to medallion layers so grants can be layer-scoped later
-- (e.g. BI role gets usage on gold only).
create schema if not exists bronze;
create schema if not exists silver;
create schema if not exists gold;
comment on schema bronze is 'Raw DP05 per vintage, one table per year. Text only.';
comment on schema silver is 'Typed, conformed star schema (dims + fact).';
comment on schema gold   is 'Analytics marts: KPIs, trends, North Star.';
