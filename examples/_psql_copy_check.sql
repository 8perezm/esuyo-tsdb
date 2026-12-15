\copy psqlcopy FROM 'trades.csv' WITH (FORMAT csv, HEADER true)
SELECT count(*) FROM psqlcopy;
