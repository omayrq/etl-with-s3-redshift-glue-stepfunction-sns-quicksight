CREATE EXTERNAL SCHEMA IF NOT EXISTS amzreviews
FROM DATA CATALOG
DATABASE 'amzreviews'
IAM_ROLE 'arn:aws:iam::528582359305:role/ETL_Redshift_Role'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

CREATE TABLE IF NOT EXISTS public.reviews (
    marketplace VARCHAR(10), customer_id VARCHAR(15), review_id VARCHAR(15),
    product_id VARCHAR(25), product_parent VARCHAR(15), product_title VARCHAR(200),
    star_rating INT, helpful_votes INT, total_votes INT,
    vine VARCHAR(5), verified_purchase VARCHAR(5), review_date DATE,
    year INT, product_category VARCHAR(25)
);


SELECT * FROM svv_external_schemas WHERE schemaname = 'amzreviews';

SELECT * FROM pg_tables WHERE tablename = 'reviews' AND schemaname = 'public';


CREATE EXTERNAL TABLE amzreviews.reviews (
    marketplace VARCHAR(10),
    customer_id VARCHAR(15),
    review_id VARCHAR(15),
    product_id VARCHAR(25),
    product_parent VARCHAR(15),
    product_title VARCHAR(200),
    star_rating INT,
    helpful_votes INT,
    total_votes INT,
    vine VARCHAR(5),
    verified_purchase VARCHAR(5),
    review_date DATE,
    year INT,
    product_category VARCHAR(25)
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"', 'escapeChar' = '\\')
STORED AS TEXTFILE
LOCATION 's3://redshift-databucket-mua/Script/'
TABLE PROPERTIES ('skip.header.line.count'='1');



-- Grant access to the external schema/catalog
GRANT USAGE ON DATABASE awsdatacatalog TO admin;

-- Also create an external schema pointing to your Glue catalog
CREATE EXTERNAL SCHEMA IF NOT EXISTS amzreviews
FROM DATA CATALOG
DATABASE 'amzreviews'
IAM_ROLE 'arn:aws:iam::528582359305:role/ETL_Redshift_Role'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

-- Grant usage on it
GRANT USAGE ON SCHEMA amzreviews TO admin;



-- Grant access to the external schema
GRANT ALL ON SCHEMA amzreviews TO admin;

-- Grant access to all tables in the external schema  
GRANT ALL ON ALL TABLES IN SCHEMA amzreviews TO admin;

-- Also grant public schema permissions
GRANT ALL ON SCHEMA public TO admin;
GRANT ALL ON ALL TABLES IN SCHEMA public TO admin;




-- Correct way to grant external schema access to IAM role
GRANT USAGE ON SCHEMA amzreviews TO admin;

-- Grant the IAM role access to external schema
GRANT ALL ON EXTERNAL SCHEMA amzreviews TO IAM_ROLE 'arn:aws:iam::528582359305:role/ETL_Glue_Role';

-- Grant public schema access
GRANT ALL ON SCHEMA public TO admin;

-- Grant table access in public schema
GRANT ALL ON ALL TABLES IN SCHEMA public TO admin;



-- Grant to the IAM role user that Glue connects as
GRANT USAGE ON SCHEMA amzreviews TO "IAMR:ETL_Glue_Role";
GRANT SELECT ON ALL TABLES IN SCHEMA amzreviews TO "IAMR:ETL_Glue_Role";
GRANT ALL ON SCHEMA public TO "IAMR:ETL_Glue_Role";
GRANT ALL ON ALL TABLES IN SCHEMA public TO "IAMR:ETL_Glue_Role";


SELECT current_user, session_user;



SELECT * FROM amzreviews.reviews LIMIT 5;

SELECT * FROM public.reviews LIMIT 1;


SELECT marketplace, customer_id, review_id, product_id, product_parent,
       product_title, star_rating, helpful_votes, total_votes,
       vine, verified_purchase, review_date, year, product_category
FROM amzreviews.reviews
WHERE year >= 2015;

-- Check what years actually exist in source data
SELECT year, COUNT(*) as cnt 
FROM amzreviews.reviews 
GROUP BY year 
ORDER BY year;

SELECT marketplace, customer_id, review_id, product_id, product_parent,
       product_title, star_rating, helpful_votes, total_votes,
       vine, verified_purchase, review_date, year, product_category
FROM amzreviews.reviews
WHERE review_id = 'US';



SELECT marketplace, year, COUNT(*) 
FROM amzreviews.reviews 
GROUP BY marketplace, year 
ORDER BY year, marketplace
LIMIT 20;

SELECT COUNT(*) FROM public.reviews;
SELECT * FROM public.reviews LIMIT 5;


-- See exact first row with all columns
    SELECT * FROM amzreviews.reviews LIMIT 1;

-- Check column names and types
SELECT columnname, columntype 
FROM SVV_EXTERNAL_COLUMNS 
WHERE schemaname = 'amzreviews' 
AND tablename = 'reviews';