SELECT 
	wh1.jour_annee,
	wh1.heure,
	wh1.heure/3600 H,
	wh1.energie_produite-wh0.energie_produite energie_produite,
	wh1.energie_consommee-wh0.energie_consommee energie_consommee,
	wh1.energie_injectee-wh0.energie_injectee energie_injectee
FROM onduleur wh0
INNER JOIN onduleur wh1
	ON wh1.heure = wh0.heure + 3600 AND wh1.jour_annee = wh0.jour_annee
;

SELECT
	jour_annee,
	heure,
	energie_produite,
	energie_consommee,
	energie_injectee
FROM onduleur
WHERE
	heure = 0
	and jour_annee = 228
;

