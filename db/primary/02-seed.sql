-- Demo data: 6 real clubs of the Kazakhstan Premier League, 84 real players, 5 gameweeks, 3 matches per gameweek.
-- Squads come from the official club squad lists for the 2026 season (kpl.kz, kazfootball.kz, sports.kz).
-- Positions and shirt numbers are from the squad lists. Prices, and preferred_foot and injured in attrs, are
-- DEMO values from a fixed formula (based on club and player slot), not real data.
INSERT INTO clubs (name, short_name) VALUES
  ('Кайрат', 'KAI'), ('Астана', 'AST'), ('Ордабасы', 'ORD'),
  ('Шахтёр Караганда', 'SHA'), ('Актобе', 'AKT'), ('Тобол', 'TOB');

-- 14 players per club: slots 1-2 GK, 3-7 DEF, 8-11 MID, 12-14 FWD.
-- nationality is set only where it is confirmed; otherwise the key is missing (jsonb_strip_nulls).
INSERT INTO players (club_id, full_name, position, price, attrs)
SELECT c.id, v.full_name, pos.position,
       pos.base + ((c.id * 13 + v.n * 17) % pos.spread),
       jsonb_strip_nulls(jsonb_build_object(
         'nationality', v.nationality,
         'shirt_number', v.shirt,
         'preferred_foot', CASE WHEN (c.id + v.n) % 3 = 0 THEN 'left' ELSE 'right' END,
         'injured', (c.id * v.n) % 11 = 0))
FROM (VALUES
  -- Kairat (Almaty)
  ('KAI',  1, 'Темирлан Анарбеков',      'Kazakhstan',  1),
  ('KAI',  2, 'Шерхан Калмурза',         'Kazakhstan', 82),
  ('KAI',  3, 'Луиш Мата',               'Portugal',    3),
  ('KAI',  4, 'Александр Мартынович',    NULL,         14),
  ('KAI',  5, 'Еркин Тапалов',           'Kazakhstan', 20),
  ('KAI',  6, 'Александр Широбоков',     NULL,         25),
  ('KAI',  7, 'Лукас Африко',            'Brazil',     44),
  ('KAI',  8, 'Дамир Касабулат',         'Kazakhstan',  4),
  ('KAI',  9, 'Олжас Байбек',            'Kazakhstan',  8),
  ('KAI', 10, 'Адилет Садыбеков',        'Kazakhstan',  6),
  ('KAI', 11, 'Ойва Юккола',             'Finland',    19),
  ('KAI', 12, 'Жоржиньо',                NULL,          7),
  ('KAI', 13, 'Эдмилсон',                NULL,          9),
  ('KAI', 14, 'Марк Гуаль',              'Spain',      28),
  -- Astana
  ('AST',  1, 'Йосип Чондрич',           'Croatia',    93),
  ('AST',  2, 'Мухаммеджан Сейсен',      'Kazakhstan', 74),
  ('AST',  3, 'Карло Бартолец',          'Croatia',     2),
  ('AST',  4, 'Бранимир Калайца',        'Croatia',     3),
  ('AST',  5, 'Кипрас Казуколовас',      'Lithuania',   5),
  ('AST',  6, 'Ян Вороговский',          'Kazakhstan', 11),
  ('AST',  7, 'Абзал Бейсебеков',        'Kazakhstan', 15),
  ('AST',  8, 'Бауыржан Исламхан',       'Kazakhstan',  9),
  ('AST',  9, 'Марин Томасов',           'Croatia',    10),
  ('AST', 10, 'Иван Башич',              NULL,          8),
  ('AST', 11, 'Динмухамед Караман',      'Kazakhstan',  7),
  ('AST', 12, 'Никола Бурич',            NULL,         29),
  ('AST', 13, 'Ннамди Аханону',          NULL,         20),
  ('AST', 14, 'Станислав Басманов',      'Kazakhstan', 72),
  -- Ordabasy (Shymkent)
  ('ORD',  1, 'Бекхан Шайзада',          'Kazakhstan',  1),
  ('ORD',  2, 'Кажымукан Толепберген',   'Kazakhstan', 13),
  ('ORD',  3, 'Ги-Марселин Килама',      NULL,          3),
  ('ORD',  4, 'Сергей Кейлер',           'Kazakhstan',  4),
  ('ORD',  5, 'Никола Антич',            NULL,          5),
  ('ORD',  6, 'Улар Жаксыбаев',          'Kazakhstan',  8),
  ('ORD',  7, 'Сергей Малый',            'Kazakhstan', 25),
  ('ORD',  8, 'Юрий Вакулко',            'Kazakhstan', 11),
  ('ORD',  9, 'Эльхан Астанов',          'Kazakhstan', 10),
  ('ORD', 10, 'Михай Кэпэцынэ',          NULL,         16),
  ('ORD', 11, 'Лео Натель',              NULL,         19),
  ('ORD', 12, 'Эвертон Мораес',          NULL,          9),
  ('ORD', 13, 'Магжан Токтыбай',         'Kazakhstan', 20),
  ('ORD', 14, 'Бьорн Йонсен',            NULL,         28),
  -- Shakhter (Karaganda)
  ('SHA',  1, 'Игорь Шацкий',            'Kazakhstan', 30),
  ('SHA',  2, 'Азамат Жомартов',         'Kazakhstan', 35),
  ('SHA',  3, 'Даулет Зайнетдинов',      'Kazakhstan',  3),
  ('SHA',  4, 'Шахсултан Зубайдилда',    'Kazakhstan',  4),
  ('SHA',  5, 'Касымжан Таипов',         'Kazakhstan', 15),
  ('SHA',  6, 'Нурхан Кагазбаев',        'Kazakhstan', 66),
  ('SHA',  7, 'Марк Богачев',            NULL,         72),
  ('SHA',  8, 'Рафаиль Оспанов',         'Kazakhstan',  8),
  ('SHA',  9, 'Максим Галкин',           NULL,         11),
  ('SHA', 10, 'Ален Айманов',            'Kazakhstan', 17),
  ('SHA', 11, 'Роман Асылбаев',          'Kazakhstan', 19),
  ('SHA', 12, 'Арман Нусип',             'Kazakhstan',  7),
  ('SHA', 13, 'Артем Литош',             NULL,          9),
  ('SHA', 14, 'Владислав Прокопенко',    NULL,         10),
  -- Aktobe
  ('AKT',  1, 'Игорь Трофимец',          NULL,          1),
  ('AKT',  2, 'Александр Заруцкий',      NULL,         16),
  ('AKT',  3, 'Талгат Кусяпов',          'Kazakhstan',  4),
  ('AKT',  4, 'Багдат Каиров',           'Kazakhstan',  5),
  ('AKT',  5, 'Дмитро Топалов',          'Ukraine',    12),
  ('AKT',  6, 'Иван Ордец',              'Ukraine',    18),
  ('AKT',  7, 'Адильхан Танжариков',     'Kazakhstan', 31),
  ('AKT',  8, 'Луиш Нани',               'Portugal',   17),
  ('AKT',  9, 'Пабло Альварес',          'Spain',      21),
  ('AKT', 10, 'Агустин Пасторица',       NULL,         14),
  ('AKT', 11, 'Яни Атанасов',            NULL,          6),
  ('AKT', 12, 'Даниэль Соса',            NULL,          7),
  ('AKT', 13, 'Артур Шушеначев',         'Kazakhstan', 11),
  ('AKT', 14, 'Виталий Латурнус',        NULL,         19),
  -- Tobol (Kostanay)
  ('TOB',  1, 'Данил Устименко',         'Kazakhstan', 44),
  ('TOB',  2, 'Юрий Мелихов',            'Kazakhstan', 25),
  ('TOB',  3, 'Неманья Кавнич',          'Montenegro',  4),
  ('TOB',  4, 'Папе Алиун Ндиайе',       'France',      5),
  ('TOB',  5, 'Марко Вукчевич',          'Montenegro', 15),
  ('TOB',  6, 'Александр Марочкин',      'Kazakhstan', 22),
  ('TOB',  7, 'Антонио Боршич',          'Croatia',    25),
  ('TOB',  8, 'Максим Мякиш',            'Belarus',     6),
  ('TOB',  9, 'Жаслан Жумашев',          'Kazakhstan',  7),
  ('TOB', 10, 'Абдулай Сиссе',           'Guinea',     13),
  ('TOB', 11, 'Мохамед Амин Талал',      'Morocco',    14),
  ('TOB', 12, 'Урош Милованович',        'Serbia',     18),
  ('TOB', 13, 'Виталий Лисакович',       'Belarus',    99),
  ('TOB', 14, 'Рубин Хебай',             'Albania',    99)
) AS v(club, n, full_name, nationality, shirt)
JOIN clubs c ON c.short_name = v.club
CROSS JOIN LATERAL (
  SELECT CASE WHEN v.n <= 2 THEN 'GK' WHEN v.n <= 7 THEN 'DEF' WHEN v.n <= 11 THEN 'MID' ELSE 'FWD' END AS position,
         CASE WHEN v.n <= 2 THEN 40 WHEN v.n <= 7 THEN 40 WHEN v.n <= 11 THEN 50 ELSE 55 END AS base,
         CASE WHEN v.n <= 2 THEN 20 WHEN v.n <= 7 THEN 30 WHEN v.n <= 11 THEN 80 ELSE 85 END AS spread
) AS pos
ORDER BY c.id, v.n;

INSERT INTO gameweeks (id, name, starts_at, ends_at)
SELECT g, 'Gameweek ' || g, DATE '2026-12-12' + (g - 1) * 7, DATE '2026-12-14' + (g - 1) * 7
FROM generate_series(1, 5) AS g;

-- Round-robin schedule: each pair of clubs meets at most once in 5 gameweeks.
-- club ids: 1 KAI, 2 AST, 3 ORD, 4 SHA, 5 AKT, 6 TOB.
INSERT INTO matches (gameweek_id, home_club_id, away_club_id, kickoff) VALUES
  (1, 1, 2, '2026-12-12 15:00+05'), (1, 3, 4, '2026-12-12 17:30+05'), (1, 5, 6, '2026-12-13 15:00+05'),
  (2, 1, 3, '2026-12-19 15:00+05'), (2, 2, 5, '2026-12-19 17:30+05'), (2, 4, 6, '2026-12-20 15:00+05'),
  (3, 1, 4, '2026-12-26 15:00+05'), (3, 2, 6, '2026-12-26 17:30+05'), (3, 3, 5, '2026-12-27 15:00+05'),
  (4, 1, 5, '2027-01-02 15:00+05'), (4, 2, 4, '2027-01-02 17:30+05'), (4, 3, 6, '2027-01-03 15:00+05'),
  (5, 1, 6, '2027-01-09 15:00+05'), (5, 2, 3, '2027-01-09 17:30+05'), (5, 4, 5, '2027-01-10 15:00+05');
