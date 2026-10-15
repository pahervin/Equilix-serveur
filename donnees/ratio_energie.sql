-- ALTER TABLE meteo DROP COLUMN direction_vent;

CREATE TABLE IF NOT EXISTS ecart
(
	jour_annee INTEGER NOT NULL,
	heure INTEGER NOT NULL,
	periode INTEGER,
	energie_produite REAL,
	energie_consommee REAL,
	ratio_energie REAL,
	PRIMARY KEY (jour_annee, heure)
)
;

DELETE FROM onduleur WHERE jour_annee*24*3600+heure < 137*24*3600+62100;

-- DELETE FROM ecart;

INSERT OR REPLACE INTO ecart
	(jour_annee, heure, periode, energie_produite, energie_consommee)
	SELECT
		wh1.jour_annee prev_jour,
		wh1.heure prev_heure,
		(wh1.jour_annee*24*3600+wh1.heure)-(wh0.jour_annee*24*3600+wh0.heure) periode,
-- 		wh1.heure/3600 H,
		wh1.energie_produite-wh0.energie_produite produite,
		wh1.energie_consommee-wh0.energie_consommee consommee
	FROM onduleur wh0
	INNER JOIN onduleur wh1
		ON wh1.jour_annee*24*3600+wh1.heure = wh0.jour_annee*24*3600+wh0.heure+900
	ORDER BY
		wh1.jour_annee,
		wh1.heure
;

UPDATE ecart
SET ratio_energie = (
	SELECT
		CASE 
			WHEN prev.irradiance*20*1.132*1.762*0.225 > 6000.0 THEN 6000.0/ecart.energie_produite/4
			ELSE prev.irradiance*20*1.132*1.762*0.225/ecart.energie_produite/4
		END AS ratio
	FROM meteo prev
	WHERE
		ecart.jour_annee*24*3600+ecart.heure = prev.jour_annee*24*3600+prev.heure
		AND ecart.energie_produite > 0
-- 		AND ecart.ratio_energie is null
)
;

COMMIT;

SELECT
	jour_annee,
	heure/3600.0,
	energie_produite*4,
	energie_consommee*4,
	ratio_energie
FROM ecart
WHERE
	energie_produite>0.0;

WITH 
energie AS (
	SELECT
		row_number() OVER (ORDER BY meteo.jour_annee*24*3600 + meteo.heure) rang,
		meteo.jour_annee*24*3600 + meteo.heure datation,
		meteo.heure,
		CASE 
			WHEN meteo.irradiance*20*1.132*1.762*0.225 > 6000.0 THEN 6000.0
			ELSE meteo.irradiance*20*1.132*1.762*0.225
		END AS estimee,
		onduleur.energie_produite produite,
		onduleur.energie_consommee consommee,
		onduleur.energie_injectee injectee
	FROM meteo
	INNER JOIN onduleur ON
		meteo.jour_annee = onduleur.jour_annee
		AND meteo.heure = onduleur.heure
	WHERE
		meteo.jour_annee BETWEEN strftime('%j', 'now', '-7 days') and strftime('%j', 'now')
	)
SELECT
	p1.datation,
	p1.heure/3600.0,
	p2.estimee,
	(p2.produite-p1.produite)*3600/(p2.datation-p1.datation) produite,
	p2.estimee - (p2.produite-p1.produite)*3600/(p2.datation-p1.datation),
	(p2.produite-p1.produite)*3600/(p2.datation-p1.datation)/(p2.estimee-350) rendement
-- 	avg((p2.produite-p1.produite)*3600/(p2.datation-p1.datation)/(p2.estimee-350)) rendement
FROM energie p1
INNER JOIN energie p2 ON
	p2.rang = p1.rang + 1
-- GROUP BY
-- 	p1.heure
;

SELECT
	strftime('%j', 'now', '-7 days')
;