UNLOAD ('
SELECT marketplace, product_category, product_id, product_title,
       COUNT(*) AS review_count, AVG(star_rating) AS avg_star_rating,
       SUM(helpful_votes) AS total_helpful_votes
FROM public.reviews
GROUP BY marketplace, product_category, product_id, product_title
HAVING COUNT(*) > 10
ORDER BY total_helpful_votes DESC, avg_star_rating DESC
')
TO 's3://etl-scripts-bucket-mua/output/topreviews_'
IAM_ROLE 'arn:aws:iam::528582359305:role/ETL_Redshift_Role'
PARQUET;