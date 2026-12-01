COPY badges FROM 'datasets/so_full/sf1/Badges.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY comments FROM 'datasets/so_full/sf1/Comments.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY users FROM 'datasets/so_full/sf1/Users.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY tags FROM 'datasets/so_full/sf1/Tags.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY posts FROM 'datasets/so_full/sf1/Posts.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY votes FROM 'datasets/so_full/sf1/Votes.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY posthistory FROM 'datasets/so_full/sf1/PostHistory.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
COPY postlinks FROM 'datasets/so_full/sf1/PostLinks.csv' (DELIMITER ',', NULL '', QUOTE '"', ESCAPE '"');
