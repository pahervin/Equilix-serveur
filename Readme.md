Equilix est une application de pilotage des équipements consommant l'énergie produite par une installation photovoltaïque.

* Estime la production photovoltaïque d'après les prévisions météo
* Surveille la production photovoltaïque réelle
* Surveille la consommation prélevée sur le réseau
* Surveille l'énergie photovoltaïque injectée sur le réseau
* Limite la puissance consommée sur le réseau (délestage)
* Prend en compte les plages de tarification en heures creuses
* Prend en les tarifs heures peines, heures creuses et rachat
* Planifie la consommation d'énergie en fonction de l'estimation de production solaire et de la demande des équipements
* Pilote les équipements sur la base de la planification et de la production réelle
* Optimise l'utilisation de l'énergie du réseau en cas de production solaire insuffisante
* Prend en compte la consommation réelle de l'installation
* Enregistre le fonctionnement en base de données
* Fournit une API REST pour un tableau de bord

L'application supervise une installation constituée :
* d'un abonnement au réseau électrique (puissance souscrite)
* des plages d'heures creuses de l'abonnement
* d'un onduleur photovoltaïque (puissance nominale)
* d'un compteur de contrôle de l'installation photovoltaïque
* d'une collection d'équipement électrique avec fonction domotique

Les autres équipements électriques de l'installation ne sont pas piloté.
La puissance totale qu'ils consomment est mesurée et prise en compte par la supervision.

**Note :** Le délestage n'intervient que sur les équipements pilotés. 
Si, malgré les délestages, l'installation consomme plus que l'abonnement, le fournisseur de l'abonnement au réseau peut interrompre la fourniture d'électricité.

Le fonctionnement est entièrement paramétré.