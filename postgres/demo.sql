-- Запускать один раз после появления двух snapshot-записей в Iceberg.
-- psql выполняет команды отдельными транзакциями (без BEGIN).
\set ON_ERROR_STOP on
UPDATE public.robots SET workshop='Цех 2' WHERE robot_id=1;
SELECT pg_sleep(1);
UPDATE public.robots SET responsible='Сидоров' WHERE robot_id=1;
SELECT pg_sleep(1);
UPDATE public.robots SET status='maintenance' WHERE robot_id=1;
SELECT pg_sleep(1);
INSERT INTO public.robots VALUES (3,'FANUC R-2000','Цех 3','Орлов','idle');
SELECT pg_sleep(1);
DELETE FROM public.robots WHERE robot_id=3;
SELECT * FROM public.robots ORDER BY robot_id;
