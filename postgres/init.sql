CREATE TABLE public.robots (
    robot_id integer PRIMARY KEY,
    model text NOT NULL,
    workshop text NOT NULL,
    responsible text NOT NULL,
    status text NOT NULL CHECK (status IN ('working', 'idle', 'maintenance'))
);
-- Передаём полные образы строк до изменения/удаления.
ALTER TABLE public.robots REPLICA IDENTITY FULL;
CREATE PUBLICATION robots_pub FOR TABLE public.robots;
INSERT INTO public.robots VALUES
    (1, 'KUKA KR 6', 'Цех 1', 'Иванов', 'working'),
    (2, 'ABB IRB 120', 'Цех 2', 'Петров', 'idle');
