import ast
import copy
import logging
import os
import sqlite3
import sys
import time
from abc import abstractmethod
from configparser import ConfigParser
from dataclasses import dataclass
from datetime import datetime as dt, timezone, timedelta
from enum import Enum
from logging.handlers import TimedRotatingFileHandler
from operator import attrgetter
from queue import Queue
from threading import Thread, Semaphore, Event
from typing import Any, List

import ariston
import openmeteo_requests
from ariston.const import LuxPlantMode
import requests_cache
from dateutil import tz
from retry_requests import retry
from sunspec2.modbus.client import SunSpecModbusClientDeviceTCP, SunSpecModbusClientException

DureePrevisionPassee = 8

QuartHeureParHeure:int = 4

SecondesParHeure:int = 3600
SecondesParQuartHeure:int = SecondesParHeure // QuartHeureParHeure
SecondesParMinute:int = 60
HeuresParJour:int = 24
SecondesParJour:int = (HeuresParJour * SecondesParHeure)
GrammeParLitre:int = 1000
JouleParGrammeKelvin:float = 4.18
EnergieParDegreLitre:float = JouleParGrammeKelvin * GrammeParLitre / SecondesParHeure

class ModeEnergie(Enum):
    HeureCreuseMajoritaire = 1
    HeureCreuseEtSolaire =  2
    SolaireMajoritaire = 3
    SolairePur = 4

@dataclass
class PeriodeEnergie:
    debut:int
    fin:int
    mode_energie:ModeEnergie

@dataclass
class Prevision:
    datation:int
    temperature:float
    vitesse_vent:float
    irradiance:float
    jour:bool

@dataclass
class Cumuls:
    datation:int
    produite:float
    consommee:float
    injectee:float

@dataclass
class Puissance:
    datation:int
    onduleur:float
    compteur:float

@dataclass
class Energie:
    heure:int
    solaire:float
    heures_creuses:float
    planifiee:float

@dataclass
class ConfigAriston:
    username:str
    password:str
    gateway:str
    puissance:float
    temperature_min:float
    temperature_max:float

class TacheArretable(Thread):
    def __init__(self):
        Thread.__init__(self)
        self.arret = Event()

    def arreter(self):
        self.arret.set()

class TacheFile(TacheArretable):
    def __init__(self, taille_file:int=1):
        TacheArretable.__init__(self)
        self.queue = Queue(taille_file)

    def arreter(self):
        super().arreter()
        self.queue.shutdown()

class Configuration:
    """Configuration du pilotage des équipements en domotique"""
    fichier_config = f"./GEN24-balancer.properties"

    def __init__(self):
        self.niveau_journal = None
        self.fichier_journal = None
        self.fichier_stockage = None
        self.equipements = None
        self.heures_creuses = None
        self.puissance_panneau = None
        self.rendement_panneau = None
        self.surface_panneau = None
        self.nb_panneaux = None
        self.azimuth = None
        self.inclinaison = None
        self.longitude = None
        self.latitude = None
        self.calcul_prevision = None
        self.periode_prevision = None
        self.meteo_url = None
        self.periode_puissance = None
        self.compteur_id = None
        self.compteur_port = None
        self.compteur_ip = None
        self.puissance_onduleur = None
        self.periode_suivi = None
        self.onduleur_id = None
        self.onduleur_port = None
        self.onduleur_ip = None
        self.parser = None

    def charger(self):
        self.parser = ConfigParser()
        self.parser.read(Configuration.fichier_config)
        self.onduleur_ip = self.parser["onduleur"].get("adresse_ip", f"192.168.1.25")
        self.onduleur_port:int =  int(self.parser["onduleur"].get("port_ip", 502))
        self.onduleur_id:int =  int(self.parser["onduleur"].get("modbus_id", 1))
        self.periode_suivi:int =  int(self.parser["onduleur"].get("periode_suivi", SecondesParHeure/4))
        self.puissance_onduleur:int =  int(self.parser["onduleur"].get("puissance", 6000))
        self.compteur_ip =  self.parser["compteur"].get("adresse_ip", f"192.168.1.25")
        self.compteur_port:int =  int(self.parser["compteur"].get("port_ip", 502))
        self.compteur_id:int =  int(self.parser["compteur"].get("modbus_id", 200))
        self.periode_puissance:int =  int(self.parser["compteur"].get("periode_suivi", 10))
        self.meteo_url =  self.parser["meteo"].get("url", f"https://api.open_meteo.com/v1/forecast")
        self.periode_prevision:int =  int(self.parser["meteo"].get("periode_suivi", SecondesParHeure))
        self.calcul_prevision:int = int(self.parser["meteo"].get("calcul_suivi", 40 * SecondesParMinute))
        self.latitude:float =  float(self.parser["installation"].get("latitude", 48.44059))
        self.longitude:float =  float(self.parser["installation"].get("longitude", -4.62259))
        self.inclinaison:int =  int(self.parser["installation"].get("inclinaison", 44))
        self.azimuth:int =  int(self.parser["installation"].get("azimuth", -55))
        self.nb_panneaux:int = int(self.parser["installation"].get("nb_panneaux", 20))
        self.surface_panneau:float = float(self.parser["installation"].get("surface_panneau", 1.132*1.762))
        self.rendement_panneau:float = float(self.parser["installation"].get("rendement_panneau", 0.225))
        self.puissance_panneau:float = float(self.parser["installation"].get("puissance_solaire", 450.0))
        self.puissance_abonnement:float = float(self.parser["installation"].get("abonnement", 6000.0))
        self.heures_creuses:str = self.parser["installation"].get("heures_creuses", "[('00:04','06:04'),('12:34','14:34')]")
        self.equipements:str = self.parser["installation"].get("equipements", "('consommation de fond','ariston')")
        self.fichier_stockage:str =  self.parser["stockage"].get("fichier_db", f"../donnees/suivi-solaire.db")
        self.fichier_journal:str =  self.parser["journal"].get("chemin", f"../logs/suivi-solaire.log")
        self.niveau_journal:str =  self.parser["journal"].get("niveau", 'INFO')

class Compteur(SunSpecModbusClientDeviceTCP):
    """Compteur consultable via ModBus en TCP"""

    def __init__(self, modbus_id=200, ip_address="192.168.1.25", port=502):
        logger.debug("Creation du compteur")
        SunSpecModbusClientDeviceTCP.__init__(self, modbus_id, ip_address, port)
        self.semaphore = Semaphore()
        self.compteur = None
        self.puissance = None
        self.cumul_consomme = None
        self.cumul_injecte = None

    def configurer(self):
        logger.debug("Configuration du compteur")
        self.semaphore.acquire()
        self.scan()
        self.semaphore.release()
        self.compteur = self.ac_meter_an_or_ab_float[0]
        logger.info(f"Compteur configuré")

    def lire(self):
        try:
            self.semaphore.acquire()
            self.compteur.read()
            self.puissance = copy.deepcopy(self.compteur.W.value)
            self.cumul_consomme = copy.deepcopy(self.compteur.TotWhImp.value)
            self.cumul_injecte = copy.deepcopy(self.compteur.TotWhExp.value)
        except SunSpecModbusClientException as e:
            logger.error(f"Perte de communication avec le compteur {e}")
            self.disconnect()
            self.connect()
        except Exception as e:
            logger.error(f"Lecture de la puissance au compteur : {e}")
        finally:
            self.semaphore.release()

class Onduleur(SunSpecModbusClientDeviceTCP):
    """Onduleur pilotable via ModBus en TCP"""

    def __init__(self, modbus_id=1, ip_address="192.168.1.25", port=502):
        logger.debug("Creation de l'onduleur")
        SunSpecModbusClientDeviceTCP.__init__(self, modbus_id, ip_address, port)
        self.semaphore = Semaphore()

    def configurer(self):
        logger.debug("Configuration de l'onduleur")
        self.semaphore.acquire()
        self.scan()
        self.capacite = self.nameplate[0]
        self.configuration = self.settings[0]
        self.etat = self.status[0]
        self.controles = self.controls[0]
        self.onduleur = self.inverter_single_phase_float[0]
        self.regulateur = self.mppt[0]
        self.capacite.read()
        self.configuration.read()
        self.etat.read()
        self.controles.read()
        self.semaphore.release()
        logger.info(f"Onduleur configuré")

    def lire_puissance(self):
        try:
            self.semaphore.acquire()
            self.onduleur.read()
            self.puissance =  copy.deepcopy(self.onduleur.W.value)
            self.cumul = copy.deepcopy(self.onduleur.WH.value)
        except SunSpecModbusClientException as e:
            logger.error(f"Perte de communication avec l'onduleur {e}")
            self.disconnect()
            self.connect()
        except Exception as e:
            logger.error(f"Lecture de la puissance produite : {e}")
        finally:
            self.semaphore.release()
        logger.debug(f"Onduleur puissance produite : {self.puissance}")
        return self.puissance

    def lire_cumul(self):
        # try:
        #     self.semaphore.acquire()
        #     self.semaphore.release()
        # except Exception as e:
        #     logger.error(f"Lecture de l'énergie produite : {e}")
        # finally:
        #     self.connect()
        #     self.semaphore.release()
        # logger.debug(f"Onduleur - cumul energie produite : {self.cumul}")
        return self.cumul


class PrevisionMeteo:
    def __init__(self, latitude=48.44059, longitude=-4.62259, inclinaison=44, azimuth=-55):
        logger.debug("Creation des previsions météo")
        # Configuration du cache et des retries pour Open-Meteo
        cache_session = requests_cache.CachedSession('.cache', expire_after=SecondesParHeure)
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        self.openmeteo = openmeteo_requests.Client(retry_session)

        self.latitude = latitude
        self.longitude = longitude
        self.inclinaison = inclinaison
        self.azimuth = azimuth
        self.heure_coucher:int = HeuresParJour
        self.previsions:List[Prevision] = []

    def lire_previsions(self, heure_prevision):
        duree:int = 0
        heure = dt.fromtimestamp(heure_prevision).timetuple().tm_hour
        if heure == 0 or self.heure_coucher == HeuresParJour:
            # Demander les prévisions de toute la journée
            duree = HeuresParJour * QuartHeureParHeure
        elif self.heure_coucher > heure:
            # Demander les prévisions jusqu'au coucher du soleil
            duree = (self.heure_coucher - heure + 1) * QuartHeureParHeure
        else:
            # Demander les previsions de l'heure suivante
            duree = 2 * QuartHeureParHeure

        try:
            url = "https://api.open-meteo.com/v1/forecast"
            params = {
                "latitude": self.latitude,
                "longitude": self.longitude,
                "models": "meteofrance_seamless",
                "minutely_15": ["temperature_2m", "wind_speed_10m", "global_tilted_irradiance", "is_day"],
                "timezone": "GMT",
                "tilt": 44,
                "azimuth": -55,
                "forecast_minutely_15": duree,
                "past_minutely_15": DureePrevisionPassee,
            }
            reponses = self.openmeteo.weather_api(url, params=params)

            # Récupérer les données par 1/4h
            horaires = reponses[0].Minutely15()
            jour_avant:bool = False
            for i,time in enumerate(range(horaires.Time(), horaires.TimeEnd(), horaires.Interval())):
                datation:int = time
                temperature:float = horaires.Variables(0).Values(i)
                vitesse_vent:float = horaires.Variables(1).Values(i)
                irradiance:float = horaires.Variables(2).Values(i)
                jour:bool = bool(horaires.Variables(3).Values(i))
                prevision : Prevision = Prevision(datation, temperature, vitesse_vent, irradiance, jour)
                self.previsions.append(prevision)
                if heure == 0 and jour_avant and not jour:
                    jour_avant = jour
                    self.heure_coucher = dt.fromtimestamp(datation).timetuple().tm_hour

        except Exception as e:
            logger.error(f"Erreur Open-Meteo : {e}")


class Stockage:
    def __init__(self, fichier_bdd):
        logger.debug("Creation du stockage en BdD")
        self.db_file_path = fichier_bdd
        self.connexion = sqlite3.connect(':memory:', check_same_thread=False)
        self.semaphore = Semaphore()

    def charger_sauvegarde(self):
        try:
            self.semaphore.acquire()
            connexion_fichier = sqlite3.connect(self.db_file_path, check_same_thread=True)
            connexion_fichier.backup(self.connexion)
            connexion_fichier.close()
            logger.info(f"Sauvegarde chargée en mémoire à partir de {self.db_file_path}")
        except sqlite3.DatabaseError:
            logger.info("Aucune sauvegarde existante trouvée.")
        finally:
            self.semaphore.release()

    def sauvegarder(self):
        try:
            self.semaphore.acquire()
            logger.debug(f"Lancemement de la sauvegarde dans {self.db_file_path}")
            connexion_fichier = sqlite3.connect(self.db_file_path, check_same_thread=True)
            self.connexion.backup(connexion_fichier)
            connexion_fichier.close()
            logger.info(f"Sauvegarde enregistrée dans {self.db_file_path}")
        except sqlite3.DatabaseError:
            logger.error("La sauvegarde de la BdD a échouée")
        finally:
            self.semaphore.release()

    def fermer(self):
        try:
            self.semaphore.acquire()
            self.connexion.close()
            logger.info("Fermeture de la BdD")
        except sqlite3.OperationalError:
            logger.error("La fermeture de la base en memoire a échoué")
        finally:
            self.semaphore.release()

    def creer_table_puissance(self):
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS puissance
                        (
                            heure INTEGER NOT NULL PRIMARY KEY,
                            puissance_onduleur REAL,
                            puissance_compteur REAL
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_onduleur(self):
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS onduleur
                        (
                            jour_annee INTEGER NOT NULL,
                            heure INTEGER NOT NULL,
                            energie_produite REAL,
                            energie_consommee REAL,
                            energie_injectee REAL,
                            PRIMARY KEY (jour_annee, heure)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_meteo(self):
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS meteo
                        (
                            jour_annee INTEGER NOT NULL,
                            heure INTEGER NOT NULL,
                            temperature REAL NOT NULL,
                            irradiance REAL NOT NULL,
                            vitesse_vent REAL NOT NULL,
                            mise_a_jour TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            PRIMARY KEY (jour_annee, heure)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_ecart(self):
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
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
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def stocker_puissances(self, puissance:Puissance):
        try:
            self.semaphore.acquire()
            curseur = self.connexion.cursor()

            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO puissance
                VALUES (:heure, :puissance_onduleur, :puissance_compteur)
                ''',
                {
                    "heure": puissance.datation % SecondesParJour,
                    "puissance_onduleur": puissance.onduleur,
                    "puissance_compteur": puissance.compteur
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage puissance : {e}")
        finally:
            self.semaphore.release()

    def stocker_cumuls(self, cumuls:Cumuls):
        try:
            self.semaphore.acquire()
            curseur = self.connexion.cursor()
            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO onduleur
                VALUES (:jour_annee, :heure, :energie_produite, :energie_consommee, :energie_injectee)
                ''',
                {
                    "jour_annee": dt.fromtimestamp(cumuls.datation, timezone.utc).timetuple().tm_yday,
                    "heure": cumuls.datation % SecondesParJour,
                    "energie_produite": cumuls.produite,
                    "energie_consommee": cumuls.consommee,
                    "energie_injectee": cumuls.injectee
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage onduleur : {e}")
        finally:
            self.semaphore.release()

    def definir_energies(self, datation:int, periode:int):
        try:
            self.semaphore.acquire()
            jour = dt.fromtimestamp(datation, timezone.utc).timetuple().tm_yday
            heure = datation % SecondesParJour
            curseur = self.connexion.cursor()
            curseur.execute(
                '''
                INSERT OR REPLACE INTO ecart
                    (jour_annee, heure, periode, energie_produite, energie_consommee)
                    SELECT
                        wh1.jour_annee prev_jour,
                        wh1.heure prev_heure,
                        (wh1.jour_annee*24*3600+wh1.heure)-(wh0.jour_annee*24*3600+wh0.heure),
                        wh1.energie_produite-wh0.energie_produite,
                        wh1.energie_consommee-wh0.energie_consommee
                    FROM onduleur wh0
                    INNER JOIN onduleur wh1
                        ON wh1.jour_annee*24*3600 + wh1.heure >= wh0.jour_annee*24*3600 + wh0.heure + :periode
                        AND wh1.jour_annee = :jour
                        AND wh1.heure = :heure
                ''',
                {
                    'jour':jour,
                    'heure':heure,
                    'periode':periode
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage ecarts : {e}")
        finally:
            self.semaphore.release()

    def definir_ratio(self, coefficient: float):
        try:
            self.semaphore.acquire()
            curseur = self.connexion.cursor()
            curseur.execute(
                '''
                UPDATE ecart
                SET ratio_energie = (
                    SELECT
                        prev.irradiance * :coefficient / ecart.energie_produite
                    FROM meteo prev
                    WHERE
                        ecart.jour_annee*24*3600+ecart.heure = prev.jour_annee*24*3600+prev.heure
                        AND ecart.energie_produite > 0
                        AND ecart.ratio_energie is null
                )
                ''',
                {
                    'coefficient':coefficient
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage ecarts : {e}")
        finally:
            self.semaphore.release()

    def stocker_meteo(self, previsions):
        try:
            self.semaphore.acquire()
            curseur = self.connexion.cursor()
            # Stockage des données météo horaires (GMT+0)
            for prevision in previsions:
                if prevision.jour:
                    curseur.execute(
                        '''
                        INSERT OR REPLACE INTO meteo
                        VALUES (
                            :jour_annee,
                            :heure,
                            :temperature,
                            :irradiance,
                            :vitesse_vent,
                            :mise_a_jour
                        )
                        ''',
                        {
                            "jour_annee": dt.fromtimestamp(prevision.datation, tz=timezone.utc).timetuple().tm_yday,
                            "heure": prevision.datation % SecondesParJour,
                            "temperature": prevision.temperature,
                            "irradiance": prevision.irradiance,
                            "vitesse_vent": prevision.vitesse_vent,
                            "mise_a_jour": dt.now(tz=timezone.utc).timestamp()
                        }
                    )

            self.connexion.commit()
            logger.info("Données météo stockées en mémoire (GMT+0).")
        except Exception as e:
            logger.error(f"Erreur stockage meteo : {e}")
        finally:
            self.semaphore.release()

    def initier_journee(self):
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        # Vider la table des puissances
        cursor.execute('''
            DELETE FROM puissance
        ''')
        self.connexion.commit()
        self.semaphore.release()


class Equipement(TacheFile):

    @dataclass
    class Action:
        commande:str
        valeur:Any

    def __init__(self):
        TacheFile.__init__(self)
        self.puissance_max:float = 0.0
        self.heure_modif:int = int(dt.now(tz=timezone.utc).timestamp())
        self.priorite:int = 1
        self.marge_activation:float = 0.0
        self.demande_energie:float = 0.0
        self.puissance_consommee:float = 0.0
        self.en_fonctionnement:bool = False

    @abstractmethod
    def configurer(self, parser:ConfigParser):
        pass

    @abstractmethod
    def estimer_demande(self, datation:int):
        pass

    @abstractmethod
    def reserver_energie(self, energies: List[Energie], solaire_pur:bool):
        pass

    @abstractmethod
    def reduire_puissance(self, puissance_disponible:float):
        pass

    @abstractmethod
    def augmenter_puissance(self, puissance_disponible:float):
        pass


class ConsommationDeFond(Equipement):

    def __init__(self):
        Equipement.__init__(self)

    def configurer(self, parser:ConfigParser):
        logger.info("Configuration de la consommation de fond")
        self.puissance_max = float(parser["installation"].get("puissance_de_fond", 400.0))
        self.priorite = int(parser["installation"].get("priorite", 0))
        self.puissance_consommee = self.puissance_max


    def estimer_demande(self, datation:int):
        self.demande_energie = self.puissance_max

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool):
        tranche_energie = self.puissance_max / QuartHeureParHeure
        for energie in energies:
            energie_estimee:float = energie.solaire
            if not solaire_pur:
                energie_estimee += energie.heures_creuses
            if energie_estimee-energie.planifiee > tranche_energie:
                energie.planifiee += tranche_energie

    def reduire_puissance(self, puissance_disponible:float):
        return 0.0

    def augmenter_puissance(self, puissance_disponible:float):
        return self.puissance_max

    def run(self):
        logger.info("Tache éphémère de la consommation de fond")
        self.estimer_demande(None)


class EquipementToutOuRien(Equipement):

    def __init__(self):
        Equipement.__init__(self)

    def reduire_puissance(self, puissance_disponible:float):
        puissance_liberee:float = 0.0
        if puissance_disponible < 0.0 and self.en_fonctionnement:
            puissance_liberee = self.puissance_consommee
            self.puissance_consommee = 0.0
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible:float):
        puissance_reservable = self.puissance_max-self.puissance_consommee
        if puissance_disponible > puissance_reservable * (1.0 + self.marge_activation/100.0) and not self.en_fonctionnement :
            # Affecter la puissance necessaire à l'équipement
            self.puissance_consommee = self.puissance_max
        else:
            # Ne pas prélever de puissance supplementaire
            puissance_reservable = 0.0
        return puissance_reservable


class EquipementAriston(EquipementToutOuRien):
    def __init__(self):
        EquipementToutOuRien.__init__(self)
        self.semaphore = Semaphore()
        self.temperature_eau:float = 0.0
        self.temperature_consigne : float = 0.0

    def configurer(self, parser:ConfigParser):
        logger.info(f"Configuration équipement Ariston")
        self.username:str =  parser["ariston"].get("username", f"hanet.r20@gmail.com")
        self.password:str = parser["ariston"].get("password", f"Ariston&Nous2")
        self.gateway:str = parser["ariston"].get("gateway", 'F42DC9B041DC')
        self.capacite:float = float(parser["ariston"].get("capacite", 80.0))
        self.puissance_max:float = float(parser["ariston"].get("puissance", 1500.0))
        self.temperature_max:float = float(parser["ariston"].get("temperature_max", 60.0))
        self.temperature_min:float = float(parser["ariston"].get("temperature_min", 45.0))
        self.periode_suivi:int = int(parser["ariston"].get("periode_suivi", SecondesParMinute))
        self.marge_activation:float = float(parser["ariston"].get("marge_activation", 5.0))
        self.priorite = int(parser["ariston"].get("priorite", 1))

    def estimer_demande(self, datation:int):
        self.demande_energie = (self.temperature_max-self.temperature_eau) * self.capacite * EnergieParDegreLitre
        if datation % self.periode_suivi == 0:
            action = EquipementToutOuRien.Action('suivi',0)
            self.queue.put(action)

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool):
        demande = (self.temperature_max-self.temperature_eau) * self.capacite * EnergieParDegreLitre
        tranche_energie = self.puissance_max / QuartHeureParHeure
        for energie in energies:
            energie_estimee:float = energie.solaire
            if not solaire_pur:
                energie_estimee += energie.heures_creuses
            if energie_estimee-energie.planifiee > tranche_energie and demande > 0.0:
                energie.planifiee += tranche_energie
                demande -= tranche_energie

    def reduire_puissance(self, puissance_disponible:float):
        puissance_liberee = super().reduire_puissance(puissance_disponible)
        try:
            if puissance_liberee > 0.0 and self.temperature_consigne >= self.temperature_max:
                action = EquipementToutOuRien.Action('temperature_max',self.temperature_min)
                logger.info(f"{__name__} : temperature = {action.valeur}")
                self.queue.put(action)
        except Exception as e:
            logger.error(f"{__class__}.{__name__} : {e}")
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible:float):
        puissance_reservable = super().augmenter_puissance(puissance_disponible)
        try:
            if puissance_reservable > 0.0 and self.temperature_consigne < self.temperature_max:
                action = EquipementToutOuRien.Action('temperature_max',self.temperature_max)
                self.queue.put(action)
        except Exception as e:
            logger.error(f"{__class__}.{__name__} : {e}")
        return puissance_reservable

    def run(self):
        logger.info("Lancement equipement Ariston")
        self.equipt = ariston.hello(self.username,self.password,self.gateway,language_tag='fr-FR')
        self.equipt.update_state()
        self.temperature_eau = copy.deepcopy(self.equipt.water_heater_current_temperature)
        self.en_fonctionnement = copy.deepcopy(self.equipt.is_heating)
        logger.info(f"{__class__.__name__} : en fonction = {self.en_fonctionnement}, température = {self.temperature_eau}")
        self.estimer_demande(0)
        while not self.arret.is_set():
            try:
                action:EquipementToutOuRien.Action = self.queue.get()
                self.semaphore.acquire()
                match action.commande:
                    case 'temperature_max':
                        logger.info(f"{__class__.__name__} : consigne température = {action.valeur}")
                        self.equipt.api.set_evo_temperature(self.gateway,float(action.valeur))
                    case 'mode':
                        logger.info(f"{__class__.__name__} : mode = {action.valeur}")
                        if not self.equipt.water_heater_mode_value == LuxPlantMode.BOOST:
                            self.equipt.api.set_evo_mode(self.gateway,action.valeur)
                    case 'suivi':
                        pass
                self.equipt.update_state()
                self.temperature_eau = copy.deepcopy(self.equipt.water_heater_current_temperature)
                en_fonctionnement = copy.deepcopy(self.equipt.is_heating)
                self.temperature_consigne = copy.deepcopy(self.equipt.water_heater_target_temperature)
                if not en_fonctionnement == self.en_fonctionnement:
                    self.en_fonctionnement = en_fonctionnement
                    logger.info(f"{__class__.__name__} : en fonction = {self.en_fonctionnement}, température = {self.temperature_eau}")
                if self.en_fonctionnement:
                    self.puissance_consommee = self.puissance_max
                else:
                    self.puissance_consommee = 0.0
            except Exception as e:
                logger.error(f"Equipement Ariston : {e}")
            finally:
                self.semaphore.release()
        logger.info("Equipement Ariston arrêté")


class Repartiteur(TacheFile):
    def __init__(self, configuration:Configuration):
        TacheFile.__init__(self)
        self.configuration = configuration
        self.rendement_surface = configuration.nb_panneaux * configuration.surface_panneau * configuration.rendement_panneau
        self.puissance_abonnement:float = configuration.puissance_abonnement
        self.heures_creuses:List[List[int]] = []
        heures_creuses = ast.literal_eval(configuration.heures_creuses)
        for periode_str in heures_creuses:
            periode:List[int] = []
            for horaire_str in periode_str:
                horaire = time.strptime(horaire_str, "%H:%M")
                periode.append(horaire.tm_hour * SecondesParHeure + horaire.tm_min * SecondesParMinute)
            self.heures_creuses.append(periode)
        self.equipements = []
        self.puissance_installee:float = 0.0
        self.irradiance_moyenne :float = 0.0
        self.periodes_energie:List[PeriodeEnergie] = [PeriodeEnergie(0,SecondesParJour,ModeEnergie.HeureCreuseEtSolaire)]
        self.mode_courant:ModeEnergie = None
        self.semaphore = Semaphore()

    def configurer(self):
        # Liste des équipements pilotés
        equipements = []
        for nom_equipement in ast.literal_eval(configuration.equipements):
            equipement = None
            match nom_equipement:
                case 'consommation de fond':
                    equipement = ConsommationDeFond()
                case 'ariston':
                    equipement = EquipementAriston()
            equipement.configurer(configuration.parser)
            equipements.append(equipement)
        self.equipements = sorted(equipements, key=attrgetter('priorite'))

    def lancer(self):
        logger.info("Lancement du répartiteur")
        for equipement in self.equipements:
            self.puissance_installee += equipement.puissance_max
            equipement.start()
        self.start()

    def arreter(self):
        super().arreter()
        for equipement in self.equipements:
            equipement.arreter()
            equipement.join(1)

    def run(self):
        while not self.arret.is_set():
            try:
                donnees = self.queue.get()
                self.semaphore.acquire()
                match type(donnees).__name__:
                    case Puissance.__name__:
                        self.repartir(donnees)
                    case list.__name__:
                        # Planifier l'utilisation de l'énergie entre le lever et le coucher du soleil
                        previsions:List[PrevisionMeteo] = copy.deepcopy(donnees)
                        if len(previsions) > DureePrevisionPassee:
                            energies = self.estimer_production(previsions)
                            if len(energies) > 0:
                                self.planifier(energies)
            except Exception as e:
                logger.error(f"Tache Répartiteur : {e}")
            finally:
                self.semaphore.release()
        logger.info("Tache répartiteur arrêtée")

    def evaluer_disponibilite(self, puissance:Puissance):
        # La puissance disponible est négative en cas de surconsommation par rapport à la planification
        puissance_disponible:float = 0.0
        if puissance.compteur > self.puissance_abonnement:
            puissance_disponible = self.puissance_abonnement - puissance.compteur
        else:
            mode_energie:ModeEnergie = ModeEnergie.SolairePur
            for periode_energie in self.periodes_energie:
                if periode_energie.debut <= puissance.datation % SecondesParJour < periode_energie.fin:
                    mode_energie = periode_energie.mode_energie
                    break
            match mode_energie:
                case ModeEnergie.SolairePur:
                    # En solaire pur les équipements ne doivent pas puisser sur le reseau
                    puissance_disponible = -puissance.compteur
                case ModeEnergie.SolaireMajoritaire:
                    puissance_disponible = puissance.onduleur - puissance.compteur
                case ModeEnergie.HeureCreuseEtSolaire:
                    if puissance.compteur > 0.0:
                        puissance_disponible = configuration.puissance_abonnement - puissance.compteur
                    else:
                        puissance_disponible = configuration.puissance_abonnement + puissance.onduleur + puissance.compteur
                case ModeEnergie.HeureCreuseMajoritaire:
                    puissance_disponible = configuration.puissance_abonnement - puissance.compteur
            if not self.mode_courant == mode_energie:
                self.mode_courant = mode_energie
                logger.info(f"Mode énergie : {mode_energie}, puissance compteur : {puissance.compteur}")
        return puissance_disponible

    def repartir(self, puissance:Puissance):
        # Déterminer la puissance consommée instantannée
        self.puissance_consommee = 0.0
        for equipement in self.equipements:
            self.puissance_consommee += equipement.puissance_consommee
            equipement.estimer_demande(puissance.datation)
        # Déterminer si la puissance consommée dépasse la puissance planifiée
        puissance_disponible = self.evaluer_disponibilite(puissance)
        # Reduire la puissance des équipements les moins prioritaires
        for equipement in sorted(self.equipements, key=attrgetter('priorite'), reverse=True):
            puissance_disponible += equipement.reduire_puissance(puissance_disponible)
        # Augmenter la puissance des équipements les plus prioritaires
        for equipement in self.equipements:
            puissance_disponible -= equipement.augmenter_puissance(puissance_disponible)

    def estimer_production(self, previsions:List[Prevision]):
        """
        Estime la production d'énergie à partir des prévisions météo et de la configuration de l'installation

        :param previsions: Liste des previsions météo par 1/4 h (pour le quart d'heure précédant)
        :returns: Liste de l'énergie solaire estimée par 1/4 h et de l'énergie disponible par abonnement
        """
        energies = {}
        maintenant = dt.now(timezone.utc).timestamp()
        irradiance_moyenne = 0.0
        for index in range(DureePrevisionPassee, len(previsions)-1):
            irradiance_moyenne += previsions[index].irradiance
        irradiance_moyenne /= (len(previsions) - DureePrevisionPassee)
        if len(previsions) == HeuresParJour * QuartHeureParHeure + DureePrevisionPassee:
            self.irradiance_moyenne = irradiance_moyenne
            logger.info(f"Energie estimée sur 24h : {round(self.irradiance_moyenne * self.rendement_surface * HeuresParJour)} Wh")

        if previsions[DureePrevisionPassee].jour and irradiance_moyenne > self.irradiance_moyenne /2:
            for prevision in previsions:
                # Ignorer les prévisions passées
                if prevision.datation >= maintenant - SecondesParQuartHeure:
                    # Tronquer la date des prévisions, convertir l'irradiance en energie par période
                    energie = Energie(prevision.datation % SecondesParHeure, prevision.irradiance * self.rendement_surface / QuartHeureParHeure, 0.0, 0.0)
                    energies[energie.heure] = energie

            tranche_heure_creuse = configuration.puissance_abonnement / QuartHeureParHeure
            minuit = dt.now().replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=tz.tzlocal())
            for periode in self.heures_creuses:
                for heure_creuse in range(periode[0], periode[1], SecondesParQuartHeure):
                    # Convertir les heures creuses en UTC
                    heure_creuse_locale = minuit + timedelta(seconds=heure_creuse)
                    heure_creuse_utc = heure_creuse_locale.astimezone(tz.tzutc())
                    horaire_utc = heure_creuse_utc.timestamp() % SecondesParJour
                    # Aligner les periodes heures creuses avec les périodes de prévision
                    horaire_utc = (horaire_utc // SecondesParQuartHeure) * SecondesParQuartHeure
                    if horaire_utc in energies:
                        # Ajouter l'énergie de l'abonnement à l'énergie solaire en periode solaire
                        energies[horaire_utc].heures_creuses = tranche_heure_creuse
                    else:
                        # Ajouter les plages d'heure creuse hors période solaire
                        energies[horaire_utc] = Energie(horaire_utc, 0.0, tranche_heure_creuse, 0.0)
        return list(energies.values())

    def planifier(self, energies:List[Energie]):
        """
        Planifie l'alimentation des équipements pilotés en fonction de la demande des équipements, de la prévision de production et des heures creuses

        Privilégie l'utilisation de la production solaire.
        Combine l'utilisation de la production solaire avec le réseau en cas d'ensoleillement insuffisant
        Privilégie l'utilisation du réseau en heures creuses

        :param energies: prévision de la production solaire par 1/4 heure
        """
        # Prioriser la planification de consommation de la production solaire sur les périodes de faible production
        energies_croissantes = sorted(energies, key=attrgetter('solaire'))
        # Simuler l'utilisation de l'énergie par les equipements
        energie_demandee:float = 0.0
        for equipement in self.equipements:
            equipement.reserver_energie(energies_croissantes, True)
            energie_demandee += equipement.demande_energie
        energie_planifiee:float = sum(energie.planifiee for energie in energies_croissantes)
        # Vérifier si la demande est couverte par la production estimée
        if energie_demandee <= energie_planifiee:
            # Planifier la consommation de l'énergie uniquement sur la production solaire
            self.periodes_energie = [PeriodeEnergie(0, SecondesParJour, ModeEnergie.SolairePur)]
        # Vérifier que la demande est couverte par la production majorée
        elif energie_planifiee * 2 >  energie_demandee:
            # PLanifier la consommation de l'énergie sur production solaire avec débordement sur l'abonnement
            self.periodes_energie = [PeriodeEnergie(0, SecondesParJour, ModeEnergie.SolaireMajoritaire)]
        else:
            # Re-simuler l'utilisation de l'énergie par les équipements
            for energie in energies_croissantes:
                energie.planifiee = 0.0
            for equipement in self.equipements:
                equipement.reserver_energie(energies_croissantes, False)
            # Vérifier que la demande est couverte avec l'apport des heures creuses
            energie_planifiee = sum(energie.planifiee for energie in energies_croissantes)
            self.periodes_energie = []
            debut_periode = 0
            if energie_planifiee > energie_demandee:
                # Planifier la consommation d'énergie uniquement en solaire et en heures creuses
                for periode in self.heures_creuses:
                    self.periodes_energie.append(PeriodeEnergie(debut_periode,periode[0],ModeEnergie.SolairePur))
                    self.periodes_energie.append(PeriodeEnergie(periode[0],periode[1],ModeEnergie.HeureCreuseEtSolaire))
                    debut_periode = periode[1]
                self.periodes_energie.append(PeriodeEnergie(debut_periode,SecondesParJour,ModeEnergie.SolairePur))
            else:
                # PLanifier la consommation de l'énergie majoritairement en solaire et heures creuses
                for periode in self.heures_creuses:
                    self.periodes_energie.append(PeriodeEnergie(debut_periode,periode[0],ModeEnergie.HeureCreuseMajoritaire))
                    self.periodes_energie.append(PeriodeEnergie(periode[0],periode[1],ModeEnergie.HeureCreuseEtSolaire))
                    debut_periode = periode[1]
                self.periodes_energie.append(PeriodeEnergie(debut_periode,SecondesParJour,ModeEnergie.HeureCreuseMajoritaire))
        logger.debug(f"Periodes energie : {self.periodes_energie}")


class SuiviPeriodique(TacheArretable):
    def __init__(self, periode):
        TacheArretable.__init__(self)
        self.periode = int(periode)
        self.arret = Event()


class SuiviPuissance(SuiviPeriodique):
    def __init__(self, periode:int, onduleur:Onduleur, compteur:Compteur, stockage:TacheFile, repartiteur:TacheFile):
        SuiviPeriodique.__init__(self, periode)
        self.onduleur:Onduleur = onduleur
        self.compteur:Compteur = compteur
        self.stockage:TacheFile = stockage
        self.repartiteur:TacheFile = repartiteur

    def run(self):
        '''Tache de suivi de la puissance W en SunSpec/ModBus'''
        logger.info("Lancement de la tache de suivi de la puissance")

        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        while not self.arret.is_set():
            maintenant = dt.now(tz=timezone.utc).timestamp()
            echeance += self.periode
            delai = echeance - maintenant
            logger.debug(
                f"Puissance - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
            try:
                self.arret.wait(delai)
                # Récupérer le puissance mesurée par le l'onduleur et le compteur
                puissance_generee = self.onduleur.lire_puissance()
                self.compteur.lire()
                # Déclencher le stockage de la puissance
                puissance = Puissance(echeance, puissance_generee, self.compteur.puissance)
                if puissance_generee and self.stockage:
                    self.stockage.queue.put(puissance)
                self.repartiteur.queue.put(puissance)
            except Exception as e:
                logger.error(f"Tache puissance : {e}")
        logger.info("Tache puissance arrêtée")

class SuiviEnergie(SuiviPeriodique):
    def __init__(self, periode:int, onduleur:Onduleur, compteur:Compteur, tache:TacheFile, stockage:Stockage):
        SuiviPeriodique.__init__(self,periode)
        self.onduleur:Onduleur = onduleur
        self.compteur:Compteur = compteur
        self.tache:TacheFile = tache
        self.stockage:Stockage = stockage

    def run(self):
        '''Tache de suivi de l'énergie Wh en SunSpec/ModBus'''
        logger.info("Lancement de la tache de suivi de l'energie")
        # Cadencer le suivi de l'énergie
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        while not self.arret.is_set():
            maintenant = dt.now(tz=timezone.utc).timestamp()
            echeance += self.periode
            delai = echeance - maintenant
            logger.debug(
                f"Energie - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
            try:
                self.arret.wait(delai)
                # Récupérer l'énergie mesuré par l'onduleur et le compteur
                self.onduleur.lire_cumul()
                # Déclencher le stockage de l'énergie
                cumuls = Cumuls(echeance, self.onduleur.cumul, self.compteur.cumul_consomme, self.compteur.cumul_injecte)
                if self.tache:
                    self.tache.queue.put(cumuls)
                # Sauvegarde quotidienne de la base
                if echeance % SecondesParJour == 0: # Il est 0h UTC
                    self.stockage.sauvegarder()
                    self.stockage.initier_journee()
            except Exception as e:
                logger.error(f"Tache de suivi de l'énergie : {e}")
        logger.info("Tache énergie arrêtée")


class SuiviMeteo(SuiviPeriodique):
    def __init__(self, duree_calcul:int, meteo:PrevisionMeteo, stockage:TacheFile, repartiteur:TacheFile):
        SuiviPeriodique.__init__(self,SecondesParHeure)
        self.duree_calcul = duree_calcul
        self.meteo:PrevisionMeteo = meteo
        self.stockage:TacheFile = stockage
        self.repartiteur:TacheFile = repartiteur

    def run(self):
        """
        Tache de suivi des prévisions via l'API open-meteo

        Cadence la collecte des prévisions météo et les diffuse
        """
        logger.info("Lancement de la tache de suivi de la meteo")
        # Cadencer les prévisions météo
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        echeance += self.duree_calcul
        while not self.arret.is_set():
            maintenant = dt.now(tz=timezone.utc).timestamp()
            logger.debug(f"Previsions - maintenant: {dt.fromtimestamp(maintenant).strftime('%Y-%m-%d %H:%M:%S')}")
            # Recupérer les prévisions au lancement
            try:
                self.meteo.lire_previsions(dt.fromtimestamp(maintenant).timetuple().tm_hour)
                # Déclencher le stockage des prévisions météo
                if self.stockage:
                    self.stockage.queue.put(self.meteo.previsions)
                # Transmettre les prévisions au répartiteur
                if self.repartiteur:
                    self.repartiteur.queue.put(self.meteo.previsions)
                echeance += self.periode
                logger.debug(
                    f"Previsions - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                delai = echeance - maintenant
                self.arret.wait(delai)
            except Exception as e:
                logger.error(f"Tache meteo : {e}")
        logger.info("Tache météo arrêtée")


'''Pilote l'enregistrement des puissances relevées'''
class StockagePuissance(TacheFile):
    def __init__(self, stockage:Stockage):
        TacheFile.__init__(self)
        self.stockage = stockage

    def run(self):
        logger.info("Lancement de la stockage de la puissance")
        while not self.arret.is_set():
            try:
                puissances = self.queue.get()
                if puissances:
                    self.stockage.stocker_puissances(puissances)
            except Exception as e:
                logger.error(f"Stockage de la puissance : {e}")
        logger.info("Stockage de la puissance arrêté")

'''Pilote l'enregistrement des données de l'oduleure'''
class StockageOnduleur(TacheFile):
    def __init__(self, configuration:Configuration, stockage:Stockage):
        TacheFile.__init__(self)
        self.stockage = stockage
        self.coeff_puissance = configuration.nb_panneaux * configuration.surface_panneau * configuration.rendement_panneau

    def run(self):
        logger.info("Lancement du stockage de l'onduleur")
        while not self.arret.is_set():
            try:
                cumuls:Cumuls = self.queue.get()
                if cumuls:
                    # Enregistrer les valeurs des compteurs (Wh)
                    self.stockage.stocker_cumuls(cumuls)
                    # Calculer les énergies produite et consommée par période
                    # self.stockage.definir_energies(cumuls.datation, configuration.periode_suivi)
                    # Calculer le ratio de puissance
                    # self.stockage.definir_ratio(self.coeff_puissance)
            except Exception as e:
                logger.error(f"Stockage de l'onduleur : {e}")
        logger.info("Stockage de l'onduleur arrêté")


class StockageMeteo(TacheFile):
    def __init__(self, stockage:Stockage):
        TacheFile.__init__(self, 2)
        self.stockage = stockage

    def run(self):
        logger.info("Lancement de la stockage de la meteo")
        while not self.arret.is_set():
            try:
                previsions = self.queue.get()
                if not(previsions is None):
                    self.stockage.stocker_meteo(previsions)
            except Exception as e:
                logger.error(f"Stockage de la meteo : {e}")
        logger.info("Stockage de la météo arrêté")


class Ordonnanceur:
    def __init__(self, configuration:Configuration):
        logger.info("Creation  de l'ordonnanceur")
        self.configuration:Configuration = configuration
        self.onduleur = Onduleur()
        self.compteur = Compteur()
        self.meteo = PrevisionMeteo()
        self.stockage = Stockage(configuration.fichier_stockage)
        self.stockage_puissance = StockagePuissance(self.stockage)
        self.stockage_onduleur = StockageOnduleur(configuration, self.stockage)
        self.stockage_meteo = StockageMeteo(self.stockage)
        self.repartiteur = Repartiteur(configuration)
        self.suivi_puissance = SuiviPuissance(configuration.periode_puissance, self.onduleur, self.compteur, self.stockage_puissance, self.repartiteur)
        self.suivi_energie = SuiviEnergie(configuration.periode_suivi, self.onduleur, self.compteur, self.stockage_onduleur, self.stockage)
        self.suivi_meteo = SuiviMeteo(configuration.calcul_prevision, self.meteo, self.stockage_meteo, self.repartiteur)

    def lancer(self):
        logger.info("Démarrage de l'application solaire avec TCP/SunSpec...")
        self.onduleur.configurer()
        self.compteur.configurer()
        self.repartiteur.configurer()
        self.stockage.charger_sauvegarde()
        self.stockage.creer_table_meteo()
        self.stockage.creer_table_onduleur()
        self.stockage.creer_table_puissance()
        self.stockage.creer_table_ecart()
        self.stockage_puissance.start()
        self.stockage_onduleur.start()
        self.stockage_meteo.start()
        self.suivi_puissance.start()
        self.suivi_energie.start()
        self.suivi_meteo.start()
        self.repartiteur.lancer()

    def surveiller(self):
        logger.info("Surveillance de l'application solaire")
        try:
            while True:
                self.suivi_meteo.join(configuration.periode_suivi)
        except :
            logger.info("Arrêt par l'utilisateur")

    def arreter(self):
        logger.info("Arrêt du répartiteur")
        self.repartiteur.arreter()
        self.repartiteur.join(1)
        logger.info("Arrêt du suivi de la meteo")
        self.suivi_meteo.arreter()
        self.suivi_meteo.join(1)
        logger.info("Arrêt du suivi de l'énergie")
        self.suivi_energie.arreter()
        self.suivi_energie.join(1)
        logger.info("Arrêt du suivi de la puissance")
        self.suivi_puissance.arreter()
        self.suivi_puissance.join(1)
        logger.info("Arret du stockage météo")
        self.stockage_meteo.arreter()
        self.stockage_meteo.join(1)
        logger.info("Arrêt du stockage du l'onduleur")
        self.stockage_onduleur.arreter()
        self.stockage_onduleur.join(1)
        logger.info("Arrêt du stockage de la puissance")
        self.stockage_puissance.arreter()
        self.stockage_puissance.join(1)
        logger.info("Sauvegarde de la BdD")
        self.stockage.sauvegarder()
        logger.info("Ordonnanceur arrêtée")

if __name__ == "__main__":
    # Définir le répertoire de travail
    abspath = os.path.abspath(__file__)
    dname = os.path.dirname(abspath)
    os.chdir(dname)

    # Charger la configuration
    configuration = Configuration()
    configuration.charger()
    logging.basicConfig(
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            TimedRotatingFileHandler(
                configuration.fichier_journal,
                when='midnight',
                utc=True,
                backupCount=7)
        ],
        level=configuration.niveau_journal
    )
    logger = logging.getLogger(__name__)
    # Lancer l'application
    ordonnanceur = Ordonnanceur(configuration)
    ordonnanceur.lancer()
    # Attendre une demande d'arrêt
    ordonnanceur.surveiller()
    # Arrêter en fermant les ressources
    ordonnanceur.arreter()
    logger.info("Application solaire arrêtée")
    sys.exit(0)