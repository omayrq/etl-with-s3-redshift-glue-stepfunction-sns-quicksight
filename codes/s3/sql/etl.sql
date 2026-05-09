TRUNCATE TABLE public.reviews;

INSERT INTO public.reviews
SELECT * FROM amzreviews.reviews
LIMIT 1000;