import logging
import os
import sys
from datetime import datetime as dt, timezone
from typing import Any, List, Dict

import uvicorn
import yaml
from fastapi import FastAPI

from configuration import Configuration, Acces
from constantes import SecondesParQuartHeure, SecondesParJour
from meteo import SuiviMeteo
from repartiteur import Repartiteur
from stockage import Stockage
from suivis import Cumuls, SuiviCompteur, SuiviOnduleur, SuiviPuissance, SuiviEnergie

"""
Construit, configure, lance et arrête l'application de supervision de l'installation photovoltaïque.

Etablit les relations entre les tâches de l'application.
Lance les tâches dans l'ordre de leurs dépendances.
Arrête les tâches progressivement, puis sauvegarde de la base
"""

configuration = Configuration(f"./equilix-serveur.yml")
acces = Acces()
onduleur = SuiviOnduleur()
compteur = SuiviCompteur()
suivi_meteo = SuiviMeteo()
stockage = Stockage()
suivi_puissance = SuiviPuissance()
suivi_energie = SuiviEnergie()
repartiteur = Repartiteur(stockage)

# Creer l'API REST
rest = FastAPI(root_path='/equilix_api')

def lancer() -> None:
    """
    Etablit les relations entre les tâches de l'application.
    Configure puis lance les tâches dans l'ordre de leurs dépendances.
    """
    logger.info("Démarrage de l'application solaire avec TCP/SunSpec...")
    minuit = dt.now(tz=timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    # Charger la configuration
    configuration.charger()
    acces.charger()
    # Configurer les taches de l'application
    onduleur.configurer(configuration["onduleur"])
    onduleur.acceder(acces["onduleur"])
    compteur.configurer(configuration["compteur"])
    compteur.acceder(acces["compteur"])
    suivi_meteo.configurer(configuration["meteo"])
    stockage.configurer(configuration["stockage"])
    suivi_puissance.periode_suivi = onduleur.periode
    suivi_energie.periode_suivi = SecondesParQuartHeure
    repartiteur.configurer(configuration["installation"])
    # Structurer les échanges de données entre taches
    onduleur.abonner([suivi_puissance, suivi_energie])
    compteur.abonner([suivi_puissance, suivi_energie])
    suivi_meteo.abonner([repartiteur, stockage])
    suivi_meteo.definir_installation(configuration["installation"])
    suivi_puissance.abonner([repartiteur, stockage])
    suivi_energie.abonner([stockage])
    repartiteur.abonner([stockage])
    # Structurer le répartiteur avec les éléments à superviser
    repartiteur.ajouter_onduleur(configuration["onduleur"])
    repartiteur.ajouter_compteur(configuration["compteur"])
    repartiteur.ajouter_equipements(configuration, acces, [stockage])
    # Initialiser la base de données en mémoire
    stockage.charger_sauvegarde()
    stockage.creer_table_meteo()
    stockage.creer_table_energie()
    stockage.creer_table_puissance()
    stockage.creer_table_chauffe_eau()
    # Initialiser les données quotidiennes
    cumul_0h = stockage.obtenir_energies(minuit.timetuple().tm_yday * SecondesParJour)
    suivi_energie.cumul_0h = cumul_0h
    suivi_energie.cumul = cumul_0h
    # Lancer le fonctionnement multi-taches
    stockage.start()
    repartiteur.lancer()
    suivi_puissance.start()
    suivi_energie.start()
    suivi_meteo.start()
    compteur.start()
    onduleur.start()

def arreter():
    """
    Arrête successivement les taches de l'application dans le respect de leurs dépendances.
    Gère la sauvegarde avant l'arrêt complet
    """
    logger.info("Arrêt du compteur")
    compteur.arreter()
    compteur.join(1)
    logger.info("Arrêt de l'onduleur")
    onduleur.arreter()
    onduleur.join(1)
    logger.info("Arrêt du suivi de la meteo")
    suivi_meteo.arreter()
    suivi_meteo.join(1)
    logger.info("Arrêt du suivi de l'énergie")
    suivi_energie.arreter()
    suivi_energie.join(1)
    logger.info("Arrêt du suivi de la puissance")
    suivi_puissance.arreter()
    suivi_puissance.join(1)
    logger.info("Arrêt du répartiteur")
    repartiteur.arreter()
    repartiteur.join(1)
    logger.info("Arrêt du stockage")
    stockage.arreter()
    stockage.join(1)
    logger.info("Sauvegarde de la BdD")
    stockage.sauvegarder(dt.now(tz=timezone.utc).timestamp())
    logger.info("Ordonnanceur arrêtée")

@rest.get("/")
def accueillir() -> str:
    return "Equilix API"

@rest.get("/puissance/datation")
async def lire_datation_puissance() -> int:
    return compteur.releve.datation

@rest.get("/puissance/installee/toutes")
async def lire_puissances_installees() -> Dict[str, float]:
    return compteur.lire_puissance_installee() | onduleur.lire_puissance_installee() | repartiteur.lire_puissances_installees()

@rest.get("/puissance/instantanee/toutes")
async def lire_puissances_instantanees() -> Dict[str, float]:
    return compteur.lire_puissance_instantanee() | onduleur.lire_puissance_instantanee() | repartiteur.puissances_instantanees

@rest.get("/energie/estimee/toutes")
async def lire_energies_estimees() -> Dict[int, float]:
    return repartiteur.lire_energies_estimees()

@rest.get("/energie/planifiee/toutes")
async def lire_energies_planifiees() -> Dict[int, float]:
    return repartiteur.lire_energies_planifiees()

@rest.get("/energie/dernieres")
async def lire_energies_planifiees() -> List[Cumuls]:
    return suivi_energie.lire_dernieres_energies()

@rest.get("/energie/instantanee/toutes")
async def lire_energies_jour() -> Dict[str, float]:
    return suivi_energie.lire_energie_jour()

@rest.get("/eau_chaude/planifiee/toutes")
async def lire_profil_eau_chaude() -> Dict[int, float]:
    return repartiteur.lire_profil_eau_chaude()

@rest.get("/etat/global")
async def lire_etat_global() -> Dict[str, Any]:
    maintenant = dt.now(tz=timezone.utc).timestamp()
    return {"Installation":{"Energies":repartiteur.etat_energie,compteur.nom:compteur.lire_etat(),onduleur.nom:onduleur.lire_etat(),suivi_meteo.nom:suivi_meteo.lire_etat(int(maintenant))},
        "Equipements":repartiteur.lire_etat()}

@rest.get("/configuration/toutes")
async def lire_configurations() -> Dict[str,Dict[str,Dict[str,Any]]]:
    return configuration

@rest.put("/configuration/valeur")
async def changer_valeur(donnee:Dict[str, str]):
    categorie = donnee['categorie']
    element = donnee['element']
    valeur = donnee['valeur']
    logger.info(f"Modification de la configuration - {categorie}-{element} = {valeur}")
    message:str = ""
    match categorie:
        case 'compteur':
            message = compteur.changer_valeur(element, valeur)
            message += repartiteur.changer_valeur_compteur(element, valeur)
        case 'onduleur':
            message = onduleur.changer_valeur(element, valeur)
            message += repartiteur.changer_valeur_onduleur(element, valeur)
        case 'meteo':
            message = suivi_meteo.changer_valeur(element, valeur)
        case 'installation':
            message = suivi_meteo.changer_valeur_installation(element, valeur)
            repartiteur.changer_valeur(element, valeur)
        case 'consommation de fond' | 'ariston' | 'wattpilot':
            message = repartiteur.changer_valeur_equipement(categorie, element, valeur)
    reponse = None
    if message:
        reponse = {'état': False, 'message': message}
    else:
        configuration.changer_valeur(categorie, element, valeur)
        reponse = {'état': True, 'message': f"{element} modifié"}
    return reponse

if __name__ == "__main__":
    # Définir le répertoire de travail
    abspath = os.path.abspath(__file__)
    dname = os.path.dirname(abspath)
    os.chdir(dname)

    with open('logs.yml') as stream:
        logs_config = yaml.safe_load(stream.read())
        logging.config.dictConfig(logs_config)
    logger = logging.getLogger(__name__)
    # Lancer l'application
    lancer()
    # Attendre une demande d'arrêt
    uvicorn.run(rest, host='0.0.0.0', port=7890)
    # Arrêter en fermant les ressources
    arreter()
    logger.info("Application solaire arrêtée")
    sys.exit(0)