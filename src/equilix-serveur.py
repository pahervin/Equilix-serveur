import ast
import asyncio
import copy
import logging
import os
import sqlite3
import sys
import time
from abc import abstractmethod
from collections import UserDict
from configparser import ConfigParser
from dataclasses import dataclass, asdict
from datetime import datetime as dt, timezone, timedelta
from enum import Enum
from math import floor
from operator import attrgetter
from queue import Queue, Empty, Full
from threading import Thread, Semaphore, Event
from tkinter.constants import VERTICAL
from typing import Any, List, Dict

import ariston
import openmeteo_requests
import requests_cache
import uvicorn
import yaml
from aiohttp import SocketTimeoutError
from ariston.const import LuxPlantMode
from dateutil import tz
from fastapi import FastAPI
from openmeteo_requests import OpenMeteoRequestsError
from retry_requests import retry
from sunspec2.modbus.client import SunSpecModbusClientDeviceTCP
from sunspec2.modbus.modbus import ModbusClientError
from wattpilot_api import (
    Wattpilot,
    LoadMode,
    CarStatus,
    AuthenticationError,
    ConnectionError as WpConnectionError,
    CommandError
)

VERTICAL = 90
LATITUDE_MAX = 90.0
LATITUDE_MIN = -90.0
LONGITUDE_MIN = -180
LONGITUDE_MAX = 180

SecondesParHeure:int = 3600
QuartHeureParHeure:int = 4
SecondesParQuartHeure:int = SecondesParHeure // QuartHeureParHeure
SecondesParMinute:int = 60
HeuresParJour:int = 24
SecondesParJour:int = (HeuresParJour * SecondesParHeure)
DureePrevisionPassee = 8
GrammeParLitre:int = 1000
WattsParKiloWatt = 1000.0
JouleParGrammeKelvin:float = 4.18
EnergieParDegreLitre:float = JouleParGrammeKelvin * GrammeParLitre / SecondesParHeure
TensionSecteur = 230


class ModeEnergie(Enum):
    Indefini = 0
    Minimal = 1
    HeureCreuseMajoritaire = 2
    HeureCreuseEtSolaire =  3
    SolaireMajoritaire = 4
    SolaireSeul = 5

    def __str__(self):
        match self.value:
            case None | ModeEnergie.Indefini:
                return "Indefini"
            case 1:
                return "Minimal"
            case 2:
                return "Heures creuses majoritaires"
            case 3:
                return "Heures creuses et solaire"
            case 4:
                return "Solaire majoritaire"
            case 5:
                return "Solaire seul"

@dataclass
class ReleveCompteur:
    datation:int = 0
    puissance:float = 0.0
    cumul_consomme:float = 0.0
    cumul_injecte:float = 0.0

@dataclass
class ReleveOnduleur:
    datation:int = 0
    puissance:float = 0.0
    cumul_energie:float = 0.0

@dataclass
class PeriodeEnergie:
    debut:int
    fin:int
    mode_energie:ModeEnergie

    def etendre(self,heure, periode) -> bool:
        if self.fin == heure:
            self.fin += periode
            return True
        else:
            return False

    def aligner(self, borne:int, periode:int) -> int:
        borne_periode = borne // periode * periode
        precedance = 0
        if borne_periode < self.debut:
            precedance = -1
        elif borne_periode > self.fin:
            precedance = 1
        else:
            if borne_periode == self.debut:
                self.debut = borne
                precedance = -1
            elif borne_periode == self.fin:
                self.fin = borne
                precedance = 1
        return precedance

@dataclass
class Prevision:
    datation:int
    temperature:float
    vitesse_vent:float
    irradiance:float
    jour:bool

@dataclass
class Cumuls:
    datation:int = 0
    produite:float = 0.0
    prelevee:float = 0.0
    injectee:float = 0.0

    def __sub__(self, autre:Cumuls):
        return Cumuls(self.datation, self.produite - autre.produite, self.prelevee - autre.prelevee, self.injectee - autre.injectee)

@dataclass
class Puissances:
    datation:int = 0
    onduleur:float = 0.0
    compteur:float = 0.0

@dataclass
class Energie:
    heure:int = 0
    solaire:float = 0.0
    heures_creuses:float = 0.0
    planifiee:float = 0.0

    def est_fusionable(self, autre) -> bool:
        return not(((self.solaire > 0.0) ^ (autre.solaire > 0.0)) or ((self.heures_creuses > 0.0) ^ (autre.heures_creuses > 0.0)))

    def definir_mode(self, mode_normal:ModeEnergie, mode_reduit:ModeEnergie) -> ModeEnergie:
        """
        Factorise la définition du mode d'énergie en fonction du contexte de la période

        :param mode_normal: Mode normal de la planification
        :param mode_reduit: Mode reduit de la planification
        :return: le mode défini pour la période
        """
        mode_periode:ModeEnergie = ModeEnergie.Indefini
        if self.heures_creuses == 0.0 and self.solaire == 0.0:
            mode_periode = mode_reduit
        elif self.heures_creuses > 0.0 and self.solaire == 0.0:
            match mode_normal:
                case ModeEnergie.HeureCreuseEtSolaire:
                    mode_periode = ModeEnergie.HeureCreuseMajoritaire
                case _:
                    mode_periode = mode_reduit
        elif self.heures_creuses == 0.0 and self.solaire > 0.0:
            match mode_normal:
                case ModeEnergie.HeureCreuseEtSolaire:
                    mode_periode = ModeEnergie.SolaireSeul
                case _:
                    mode_periode = mode_normal
        else :
            mode_periode = mode_normal
        return mode_periode

@dataclass
class ChauffeEau:
    datation:int = 0
    temperature_consigne:float = 0.0
    temperature_eau:float = 0.0
    en_chauffe:bool = False

class TacheArretable(Thread):
    def __init__(self):
        super().__init__()
        self.clients:List[TacheFile] = []
        self.arret = Event()

    def arreter(self) -> None:
        self.arret.set()

    def abonner(self, clients:List[TacheFile]) -> None:
        self.clients = clients


class SuiviPeriodique(TacheArretable):
    def __init__(self, periode:int=1):
        super().__init__()
        self.periode = periode
        self.arret = Event()

    def definir_periode(self, periode:int) -> None:
        self.periode = periode


class TacheFile(TacheArretable):
    def __init__(self, taille_file:int=1):
        super().__init__()
        self.queue = Queue(taille_file)

    def arreter(self) -> None:
        super().arreter()
        self.queue.shutdown()


class Configuration(UserDict):
    """Configuration du pilotage des équipements en domotique"""

    def __init__(self,chemin_config):
        super().__init__()
        self.chemin_config = chemin_config

    def charger(self) -> None:
        with open(self.chemin_config,'r',encoding='utf-8') as fichier:
            configurations = yaml.safe_load(fichier.read())
            for categorie,configuration in configurations.items():
                self[categorie] = configuration

    def changer_valeur(self, categorie, element, valeur):
        if self[categorie][element]['type'] == 'number':
            if '.' in valeur:
                self[categorie][element]['valeur'] = float(valeur)
            else:
                self[categorie][element]['valeur'] = int(valeur)
        else:
            self[categorie][element]['valeur'] = valeur
        with open(self.chemin_config,'w',encoding='utf-8') as fichier:
            yaml.safe_dump(self.data, fichier, allow_unicode=True, sort_keys=False)


class Acces(Dict[str,Dict[str,str]]):
    """Configuration du pilotage des équipements en domotique"""
    fichier_config = f"./acces.properties"

    def __init__(self):
        super().__init__()
        self.parser = None

    def charger(self) -> None:
        self.parser = ConfigParser()
        self.parser.read(Acces.fichier_config,encoding='utf-8')
        for section in self.parser.sections():
            self[section] = dict(self.parser.items(section))


class SuiviCompteur(SuiviPeriodique):
    """Compteur consultable via ModBus en TCP"""

    def __init__(self):
        super().__init__()
        # Elements de configuration
        self.nom:str = ""
        self.adresse_ip:str = "127.0.0.1"
        self.port:int = 502
        self.modbus_id:int = 1
        self.puissance_max:float = 0.0
        # Attributs de fonctionnement
        self.semaphore = Semaphore()
        self.client_sunspec:SunSpecModbusClientDeviceTCP|None = None
        self.compteur = None
        self.releve:ReleveCompteur = ReleveCompteur()
        self.etat:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.debug("Configuration du compteur")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","adresse_ip","port_ip","modbus_id","puissance","periode_suivi"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)
        self.client_sunspec = SunSpecModbusClientDeviceTCP(self.modbus_id, self.adresse_ip, self.port)
        self.semaphore.acquire()
        self.client_sunspec.scan()
        self.compteur = self.client_sunspec.ac_meter_an_or_ab_float[0]
        self.semaphore.release()
        logger.info(f"Compteur configuré")

    def changer_valeur(self, element, valeur) -> str | None:
        match element:
            case "nom":
                self.nom = valeur
            case "adresse_ip":
                self.adresse_ip = valeur
            case "port_ip":
                self.port = int(valeur)
            case "modbus_id":
                self.modbus_id = int(valeur)
            case "puissance":
                self.puissance_max = float(valeur)
                self.etat = {"Puissance installée":f"{round(self.puissance_max)} W"}
            case "periode_suivi":
                self.periode = int(valeur)
        return None

    def run(self) -> None:
        logger.info("Lancement de la tache de suivi du compteur")
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        try:
            while not self.arret.is_set():
                maintenant = dt.now(tz=timezone.utc).timestamp()
                echeance += self.periode
                delai = echeance - maintenant
                logger.debug(f"Compteur - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                self.arret.wait(delai)
                try:
                    if not self.client_sunspec.is_connected():
                        self.client_sunspec.connect()
                    self.semaphore.acquire()
                    self.compteur.read()
                    puissance = self.compteur.W.value
                    cumul_consomme = self.compteur.TotWhImp.value
                    cumul_injecte = self.compteur.TotWhExp.value
                    self.releve = ReleveCompteur(int(echeance), puissance, cumul_consomme, cumul_injecte)
                    for client in self.clients:
                        if client:
                            try:
                                client.queue.put(self.releve)
                            except Full as erreur:
                                logger.exception(f"Compteur - La file du client {client.name} est pleine - {erreur}")
                    logger.debug(f"Compteur - puissance mesurée : {self.releve.puissance}")
                except ModbusClientError as e:
                    logger.error(f"Compteur - Perte de communication - {e}")
                    # Tenter la reconnexion ModBus
                    self.client_sunspec.close()
                except ConnectionError | SocketTimeoutError as e:
                    logger.error(f"Compteur - Perte de connexion - {e}")
                    self.client_sunspec.close()
                except Exception as e:
                    logger.error(f"Lecture de la puissance au compteur : {e}")
                finally:
                    self.semaphore.release()
        except:
            logger.info("Tache compteur arrêtée")

    def lire_puissance_installee(self) -> Dict[str, float]:
        return {self.nom: self.puissance_max, "Injection": self.puissance_max}

    def lire_puissance_instantanee(self) -> Dict[str, float]:
        if self.releve.puissance > 0:
            return {self.nom: self.releve.puissance, "Injection": 0.0}
        else:
            return {self.nom: 0.0, "Injection": -self.releve.puissance}

    def lire_etat(self) -> Dict[str,str]:
        puissance = self.releve.puissance
        if puissance >= 0:
            self.etat["Puissance prélevée"]=f"{round(puissance)} W"
            self.etat["Puissance injectée"]="0 W"
        else:
            self.etat["Puissance prélevée"]="0 W"
            self.etat["Puissance injectée"]=f"{-round(puissance)} W"
        return self.etat


class SuiviOnduleur(SuiviPeriodique):
    """Onduleur pilotable via ModBus en TCP"""

    def __init__(self):
        super().__init__()
        self.nom:str = " "
        self.adresse_ip:str = "127.0.0.1"
        self.port:int = 502
        self.modbus_id:int = 1
        self.puissance_max:float = 0.0
        self.semaphore = Semaphore()
        self.client_sunspec:SunSpecModbusClientDeviceTCP|None = None
        self.capacite = None
        self.configuration = None
        self.status = None
        self.controles = None
        self.onduleur = None
        self.regulateur = None
        self.releve:ReleveOnduleur = ReleveOnduleur()
        self.tension:float = 0.0
        self.etat:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.debug("Configuration de l'onduleur")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","adresse_ip","port_ip","modbus_id","puissance","periode_suivi"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)
        self.client_sunspec = SunSpecModbusClientDeviceTCP(self.modbus_id, self.adresse_ip, self.port)
        self.semaphore.acquire()
        self.client_sunspec.scan()
        self.capacite = self.client_sunspec.nameplate[0]
        self.configuration = self.client_sunspec.settings[0]
        self.status = self.client_sunspec.status[0]
        self.controles = self.client_sunspec.controls[0]
        self.onduleur = self.client_sunspec.inverter_single_phase_float[0]
        self.regulateur = self.client_sunspec.mppt[0]
        self.capacite.read()
        self.configuration.read()
        self.status.read()
        self.controles.read()
        self.semaphore.release()
        logger.info(f"Onduleur configuré")

    def changer_valeur(self, element, valeur_str) -> str|None:
        match element:
            case "nom":
                self.nom = valeur_str
            case "adresse_ip":
                self.adresse_ip = valeur_str
            case "port_ip":
                self.port = int(valeur_str)
            case "modbus_id":
                self.modbus_id = int(valeur_str)
            case "puissance":
                self.puissance_max = float(valeur_str)
                self.etat = {"Puissance installée":f"{round(self.puissance_max)} W"}
            case "periode_suivi":
                self.periode = int(valeur_str)
        return None

    def run(self) -> None:
        logger.info("Lancement de la tache de suivi de l'onduleur")
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        try:
            while not self.arret.is_set():
                maintenant = dt.now(tz=timezone.utc).timestamp()
                echeance += self.periode
                delai = echeance - maintenant
                logger.debug(f"Onduleur - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                self.arret.wait(delai)
                try:
                    if not self.client_sunspec.is_connected():
                        self.client_sunspec.connect()
                    self.semaphore.acquire()
                    self.onduleur.read()
                    puissance =  self.onduleur.W.value
                    cumul = self.onduleur.WH.value
                    self.tension = self.onduleur.PhVphA.value
                    self.releve = ReleveOnduleur(int(echeance), puissance, cumul)
                    for client in self.clients:
                        if client:
                            try:
                                client.queue.put(self.releve)
                            except Full as erreur:
                                logger.exception(f"Onduleur - La file du client {client.name} est pleine - {erreur}")
                    logger.debug(f"Onduleur - puissance produite : {self.releve.puissance}")
                except ModbusClientError as e:
                    logger.error(f"Onduleur - Perte de communication - {e}")
                    # Tenter la reconnexion ModBus
                    self.client_sunspec.close()
                except ConnectionError | SocketTimeoutError as e:
                    logger.error(f"Onduleur - Perte de connexion - {e}")
                    self.client_sunspec.close()
                except Exception as e:
                    logger.error(f"Lecture de la puissance produite : {e}")
                finally:
                    self.semaphore.release()
        except:
            logger.info("Tache onduleur arrêtée")

    def lire_puissance_installee(self) -> Dict[str,float]:
        return {self.nom: self.puissance_max}

    def lire_puissance_instantanee(self) -> Dict[str,float]:
        return {self.nom: self.releve.puissance}

    def lire_etat(self) -> Dict[str,str]:
        self.etat["Puissance produite"] = f"{round(self.releve.puissance)} W"
        self.etat["Tension"] = f"{round(self.tension)} V"
        return self.etat


class SuiviMeteo(SuiviPeriodique):
    """
    Suivi périodique des prévisions météorologiques.

     Récupère sur l'API OpenMeteo les données nécessaires à l'estimation
     du fonctionnement de l'installation.
     Les prévisions sont déterminées en fonction :
     - des coordonnées de l'installation
     - de l'orientation du champ photovoltaïque
     Prends en compte le temps de calcul des prévisions pour accéder aux données les plus récentes.
     Récupère les prévisions par quart d'heure (rafraichies une fois par heure)
     """
    def __init__(self):
        super().__init__(SecondesParHeure)
        # Elements de configuration
        self.nom:str = ""
        self.url = ""
        self.duree_calcul = 0
        self.latitude = 0.0
        self.longitude = 0.0
        self.inclinaison = 0
        self.azimuth = 0
        # Attribut de fonctionnement
        cache_session = requests_cache.CachedSession('.cache', expire_after=900)
        retry_session = retry(cache_session, retries=0, backoff_factor=0.2)
        self.openmeteo = openmeteo_requests.Client(session=retry_session)
        self.previsions:List[Prevision] = []
        self.etat:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info("Configuration du suivi météo")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","url","duree_calcul"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def definir_installation(self, configurations:Dict[str,Dict[str,str]]) -> None:
        """
        Applique les paramètres

        :param valeurs: Dictionnaire de valeurs
        """
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["latitude","longitude","inclinaison","azimuth"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur_installation(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str|None:
        match element:
            case "nom":
                self.nom = valeur_str
            case "url":
                self.url = valeur_str
            case "duree_calcul":
                # Temps de calcul de prévisions météo sur OpenMeteo
                self.duree_calcul = int(valeur_str)
        return None

    def changer_valeur_installation(self, element, valeur_str) -> str | None:
        message:str|None = None
        match element:
            case "latitude":
                valeur = float(valeur_str)
                if LATITUDE_MIN < valeur < LATITUDE_MAX:
                    self.latitude = valeur
                else:
                    message = f'La latitude doit être comprise entre {LATITUDE_MIN}° et {LATITUDE_MAX}°'
            case "longitude":
                valeur = float(valeur_str)
                if LONGITUDE_MIN < valeur < LONGITUDE_MAX:
                    self.longitude = valeur
                else:
                    message = f'La longitude doit être comprise entre {LONGITUDE_MIN}° et {LONGITUDE_MAX}°'
            case "inclinaison":
                valeur = int(valeur_str)
                if 0 < valeur < VERTICAL:
                    self.inclinaison = valeur
                else:
                    message = f"L'inclinaison doit être comprise entre 0 et {VERTICAL}°"
            case "azimuth":
                valeur = int(valeur_str)
                if -180 < valeur < 180:
                    self.azimuth = valeur
                else:
                    message = f"L'azimuth doit être comprise entre -180 et +180°"
        return message

    def lire_previsions(self, heure_prevision) -> List[Prevision]:
        """
        Récupère les dernières prévisions météo calculées avec une précision d'un quart d'heure

        Récupère les prévisions sur 24h une fois par jour.
        Limite le renouvellement des prévisions aux heures de la journée

        :param heure_prevision:
        """
        previsions:List[Prevision] = []
        duree:int = HeuresParJour * QuartHeureParHeure

        try:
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
            reponses = self.openmeteo.weather_api(self.url, params=params)

            # Récupérer les données par 1/4h
            horaires = reponses[0].Minutely15()
            for i,datation in enumerate(range(horaires.Time(), horaires.TimeEnd(), horaires.Interval())):
                temperature:float = horaires.Variables(0).Values(i)
                vitesse_vent:float = horaires.Variables(1).Values(i)
                irradiance:float = horaires.Variables(2).Values(i)
                jour:bool = bool(horaires.Variables(3).Values(i))
                prevision : Prevision = Prevision(datation, temperature, vitesse_vent, irradiance, jour)
                previsions.append(prevision)
        except OpenMeteoRequestsError as e:
            logger.error(f"Erreur Open-Meteo : {e}")
        except Exception as e:
            logger.error(f"Erreur Open-Meteo : {e}")
        return previsions

    def run(self) -> None:
        """
        Tache de suivi des prévisions via l'API open-meteo

        Cadence la collecte des prévisions météo et les diffuse
        """
        logger.info("Lancement de la tache de suivi de la meteo")
        # Cadencer les prévisions météo
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        echeance += self.duree_calcul
        try:
            while not self.arret.is_set():
                maintenant = dt.now(tz=timezone.utc).timestamp()
                logger.info(f"Previsions - maintenant: {dt.fromtimestamp(maintenant).strftime('%Y-%m-%d %H:%M:%S')}")
                # Recupérer les prévisions au lancement
                try:
                    previsions = self.lire_previsions(maintenant)
                    if len(previsions):
                        self.previsions = previsions
                        for client in self.clients:
                            try:
                                client.queue.put(previsions)
                            except Full as erreur:
                                logger.exception(f"Météo - La file du client {client.name} est pleine - {erreur}")
                except Exception as e:
                    logger.error(f"Tache meteo : {e}")
                finally:
                    echeance += self.periode
                    logger.debug(
                        f"Previsions - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                    delai = echeance - maintenant
                    self.arret.wait(delai)
        except:
            logger.info("Tache météo arrêtée")

    def lire_etat(self, datation:int) -> Dict[str, str]:
        for prevision in self.previsions:
            if prevision.datation//SecondesParQuartHeure == datation//SecondesParQuartHeure:
                self.etat["Température"] = f"{round(prevision.temperature)} °C"
                self.etat["Vitesse du vent"] = f"{round(prevision.vitesse_vent,1)} Km/h"
                break
        return self.etat


class Stockage(TacheFile):
    def __init__(self):
        super().__init__(0)
        self.db_file_path:str = ""
        self.connexion:sqlite3.Connection|None = None
        self.semaphore = Semaphore()

    def configurer(self, configurations:Dict[str,Dict[str,str]]):
        logger.debug("Configuration du stockage en BdD")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        if "fichier_bdd" in valeurs:
            self.db_file_path = valeurs["fichier_bdd"]
        else:
            logger.fatal(f"{__class__.__name__} : propriété 'fichier_bdd' absente de la configuration")
        self.connexion = sqlite3.connect(':memory:', check_same_thread=False)

    def charger_sauvegarde(self) -> None:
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

    def sauvegarder(self, datation:int) -> None:
        #TODO Rotation annuelle du fichier de BdD
        try:
            logger.debug(f"Lancemement de la sauvegarde dans {self.db_file_path}")
            connexion_fichier = sqlite3.connect(self.db_file_path, check_same_thread=True)
            self.connexion.backup(connexion_fichier)
            connexion_fichier.close()
            logger.info(f"Sauvegarde enregistrée dans {self.db_file_path}")
        except sqlite3.DatabaseError:
            logger.error("La sauvegarde de la BdD a échouée")

    def fermer(self) -> None:
        try:
            self.semaphore.acquire()
            self.connexion.close()
            logger.info("Fermeture de la BdD")
        except sqlite3.OperationalError:
            logger.error("La fermeture de la base en memoire a échoué")
        finally:
            self.semaphore.release()

    def creer_table_puissance(self) -> None:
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

    def creer_table_energie(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS energie
                        (
                            jour_annee INTEGER NOT NULL,
                            heure INTEGER NOT NULL,
                            produite REAL,
                            prelevee REAL,
                            injectee REAL,
                            PRIMARY KEY (jour_annee, heure)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_meteo(self) -> None:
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

    def creer_table_chauffe_eau(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS chauffe_eau
                        (
                            datation INTEGER NOT NULL,
                            consigne REAL,
                            temperature_eau REAL,
                            en_chauffe BOOLEAN,
                            PRIMARY KEY (datation)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def run(self) -> None:
        logger.info("Lancement de la tache de stockage en BdD")
        try:
            while not self.arret.is_set():
                try:
                    donnees = self.queue.get()
                    self.semaphore.acquire()
                    match type(donnees).__name__:
                        case Puissances.__name__:
                            self.stocker_puissances(donnees)
                        case Cumuls.__name__:
                            self.stocker_cumuls(donnees)
                            # Sauvegarde quotidienne de la base
                            cumul:Cumuls = donnees
                            if cumul.datation % SecondesParHeure == 0:  # A chaque heure pleine
                                self.sauvegarder(cumul.datation)
                            if cumul.datation % SecondesParJour == 0:
                                self.initier_journee(cumul.datation)
                        case ChauffeEau.__name__:
                            self.stocker_chauffe_eau(donnees)
                        case list.__name__:
                            match type(donnees[0]).__name__:
                                case Prevision.__name__:
                                    self.stocker_meteo(donnees)
                except Exception as e:
                    logger.error(f"Tache Stockage : {e}")
                finally:
                    self.semaphore.release()
        except:
            logger.info("Tache Stockage arrêtée")

    def stocker_puissances(self, puissance:Puissances) -> None:
        try:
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

    def stocker_cumuls(self, cumuls:Cumuls) -> None:
        try:
            curseur = self.connexion.cursor()
            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO energie
                VALUES (:jour_annee, :heure, :produite, :prelevee, :injectee)
                ''',
                {
                    "jour_annee": dt.fromtimestamp(cumuls.datation, timezone.utc).timetuple().tm_yday,
                    "heure": cumuls.datation % SecondesParJour,
                    "produite": cumuls.produite,
                    "prelevee": cumuls.prelevee,
                    "injectee": cumuls.injectee
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage onduleur : {e}")

    def stocker_chauffe_eau(self, chauffe_eau:ChauffeEau) -> None:
        try:
            curseur = self.connexion.cursor()
            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO chauffe_eau
                VALUES (:datation, :consigne, :temperature_eau, :en_chauffe)
                ''',
                {
                    "datation": chauffe_eau.datation,
                    "consigne": chauffe_eau.temperature_consigne,
                    "temperature_eau": chauffe_eau.temperature_eau,
                    "en_chauffe": chauffe_eau.en_chauffe
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage onduleur : {e}")

    def stocker_meteo(self, previsions) -> None:
        try:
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
            logger.debug("Données météo stockées en BdD (GMT+0).")
        except Exception as e:
            logger.error(f"Erreur stockage meteo : {e}")

    def initier_journee(self, datation:int) -> None:
        logger.info("Initialisation des données quotidiennes")
        cursor = self.connexion.cursor()
        # Vider la table des puissances
        cursor.execute('''
            DELETE FROM puissance
        ''')
        self.connexion.commit()

    def tronquer_chauffe_eau(self, datation:int) -> None:
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        jour = dt.fromtimestamp(datation, tz=timezone.utc).timetuple().tm_yday
        cursor.execute(
            '''
            DELETE FROM chauffe_eau
            WHERE 
                datation < :datation
            ''',
            {
                "datation": datation
            })
        self.connexion.commit()
        self.semaphore.release()

    def obtenir_profil_eau_chaude(self, vitesse_chauffe:float) -> List[(int,float)]:
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        cursor.execute(
            '''
            select 
                (strftime('%H',ch2.datation,'unixepoch')*60 + strftime('%M',ch2.datation,'unixepoch'))*60 + strftime('%S',ch2.datation,'unixepoch') datation,
                avg(ch2.temperature_eau - ch1.temperature_eau) - avg(ch2.en_chauffe) * :vitesse_chauffe ecart_temperature
            from chauffe_eau ch1
            inner join chauffe_eau ch2
                on ch2.datation = ch1.datation+300
            group by
                time(ch2.datation,'unixepoch')
            ''',
            {
                "vitesse_chauffe" : vitesse_chauffe
            })
        profils = cursor.fetchall()
        self.semaphore.release()
        return profils

    def obtenir_energies(self, datation:int) -> Cumuls:
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        cursor.execute(
            '''
            SELECT
                jour_annee*24*3600 + heure datation,
                max(produite),
                max(prelevee),
                max(injectee)
            FROM energie
            WHERE
                jour_annee*24*3600 + heure <= :datation
                and heure = 0
            ''',
            {
                "datation" : datation
            })
        cumuls = cursor.fetchone()
        self.semaphore.release()
        if cumuls[0]:
            return Cumuls(cumuls[0], cumuls[1], cumuls[2], cumuls[3])
        else:
            return Cumuls(datation, 0.0, 0.0, 0.0)


class Equipement(TacheFile):

    @dataclass
    class Action:
        commande:str = 'vide'
        valeur:Any = 0.0

    def __init__(self, taille_file: int = 1):
        super().__init__(taille_file)
        self.nom:str = ""
        self.puissance_max:float = 0.0
        self.heure_modif:int = int(dt.now(tz=timezone.utc).timestamp())
        self.priorite:int = 1
        self.marge_activation:float = 0.0
        self.demande_energie:float = 0.0
        self.puissance_utilisee:float = 0.0
        self.en_fonctionnement:bool = False
        self.etat:Dict[str,str] = {}

    @abstractmethod
    def configurer(self, configurations:Dict[str,Any]) -> None:
        pass

    @abstractmethod
    def acceder(self, acces:Dict[str,Any]) -> None:
        pass

    @abstractmethod
    def estimer_demande(self, datation:int) -> float:
        pass

    def verifier_consommation(self, puissance: float, datation:int) -> float:
        """
        Actualise la puissance réellement consommée par un équipement,
        en attendant que l'équipement remonte son état.
        (Utile lorsque la période de mise à jour de l'état est longue)
        :param datation:
        :param puissance: puissance à répartir entre les équipement
        :return: la puissance restant à répartir
        """
        return puissance - self.puissance_utilisee

    @abstractmethod
    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        pass

    @abstractmethod
    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        pass

    @abstractmethod
    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        pass

    def lire_etat(self) -> Dict[str, str]:
        self.etat["Puissance utilisée"] = f"{round(self.puissance_utilisee)} W"
        return self.etat

class EquipementsNonPilotes(Equipement):

    def __init__(self):
        super().__init__(taille_file=1)

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info("Configuration de la consommation de fond")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","puissance","priorite"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str|None:
        match element:
            case "nom":
                self.nom = valeur_str
            case "puissance":
                self.puissance_max = float(valeur_str)
                self.puissance_utilisee = self.puissance_max
                self.demande_energie = self.puissance_max * HeuresParJour
                self.etat["Consommation de fond"] = f"{round(self.puissance_max)} W"
            case "priorite":
                self.priorite = int(valeur_str)
        return None

    def estimer_demande(self, datation:int|None) -> float:
        return self.demande_energie

    def verifier_consommation(self, puissance: float, datation) -> float:
        """
        La puissance utilisée par les équipements non-pilotés est
        la puissance mesurée réduite de la puissance utilisée par les équipements pilotés
        :param datation:
        :param puissance: puissance estimée non consommée par les équipements pilotés
        :return: l'erreur de répartition de puissance (valeur négative)
        """
        if puissance > 0:
            self.puissance_utilisee = puissance
            puissance = 0.0
        else:
            self.puissance_utilisee = 0.0
        return puissance

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        tranche_energie = self.puissance_max / QuartHeureParHeure
        for energie in energies:
            energie.planifiee += tranche_energie

    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        return 0.0

    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        return self.puissance_max

    def run(self) -> None:
        logger.info("Consommation de fond - Tache éphémère")
        self.estimer_demande(None)

    def lire_etat(self) -> Dict[str, Any]:
        self.etat["Puissance utilisée"] = f"{round(self.puissance_utilisee)} W"
        return self.etat


class EquipementToutOuRien(Equipement):

    def __init__(self, taille_file: int = 1):
        super().__init__(taille_file)
        self.puissance_demarrage = 0.0

    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        puissance_liberee:float = 0.0
        if puissance_disponible < 0.0 and self.en_fonctionnement:
            puissance_liberee = self.puissance_utilisee
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        puissance_reservable:float = 0.0
        if puissance_disponible > self.puissance_demarrage and not self.en_fonctionnement :
            # Affecter la puissance necessaire à l'équipement
            puissance_reservable = self.puissance_max
        return puissance_reservable


class EquipementMultiNiveaux(Equipement):
    """
    Equipement qui a plusieurs puissances de fonctionnement.
    """
    def __init__(self, taille_file: int = 1) -> None:
        super().__init__(taille_file)
        self.niveaux_puissance:List[float] = []
        self.puissance_reservee:float = 0.0

    def reduire_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        puissance_liberee:float = 0.0
        if puissance_disponible < 0.0 and self.en_fonctionnement:
            for puissance in reversed(self.niveaux_puissance):
                # Rechercher le niveau qui annule la surconsommation
                if puissance < self.puissance_reservee and self.puissance_reservee - puissance > -puissance_disponible:
                    puissance_liberee = self.puissance_reservee - puissance
                    self.puissance_reservee = puissance
                    break
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        puissance_reservable:float = 0.0
        if puissance_disponible > 0.0 :
            # Affecter la puissance necessaire à l'équipement
            for puissance in reversed(self.niveaux_puissance):
                if puissance > self.puissance_reservee and puissance - self.puissance_reservee < puissance_disponible:
                    puissance_reservable = puissance - self.puissance_reservee
                    self.puissance_reservee = puissance
                    break
        return puissance_reservable


class EquipementAriston(EquipementToutOuRien):
    @dataclass
    class Planification:
        ecart_consigne:float = 0.0
        energie_disponible:float = 0.0

    def __init__(self, stockage: Stockage) -> None:
        super().__init__(2)
        self.semaphore = Semaphore()
        # Elements de configuration
        self.capacite:float = 0.0
        self.puissance_max:float = 0.0
        self.temperature_max:float = 0.0
        self.temperature_min:float = 0.0
        self.temperature_jour = 0.0
        self.periode_suivi:int = 0
        self.marge_activation:float = 0.0
        self.periode_analyse = 0
        self.priorite = 0
        # Attributs de fonctionnement
        self.temperature_eau:float = 0.0
        self.temperature_consigne : float = 0.0
        self.datation_consigne:int = 0
        self.profil_temperature : List[(int,float)] = []
        self.planifications:Dict[int,EquipementAriston.Planification] = {}
        self.stockage:Stockage = stockage

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info(f"Configuration de l'équipement Ariston")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","capacite","puissance","temperature_max","temperature_min","periode_suivi","marge_activation","periode_analyse","priorite"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str|None:
        match element:
            case "nom":
                self.nom = valeur_str
            case "capacite":
                self.capacite = float(valeur_str)
            case "puissance":
                self.puissance_max = float(valeur_str)
                self.changer_puissance_demarrage()
            case "temperature_max":
                self.temperature_max = float(valeur_str)
            case "temperature_min":
                self.temperature_min = float(valeur_str)
                self.temperature_jour = self.temperature_min
            case "periode_suivi":
                self.periode_suivi = int(valeur_str)
            case "marge_activation":
                self.marge_activation = float(valeur_str)
                self.changer_puissance_demarrage()
            case "periode_analyse":
                self.periode_analyse = int(valeur_str)
            case "priorite":
                self.priorite = int(valeur_str)
        return None

    def changer_puissance_demarrage(self):
        if self.puissance_max and self.marge_activation:
            self.puissance_demarrage = self.puissance_max * (1 + self.marge_activation / 100.0)

    def acceder(self, acces:Dict[str,str]) -> None:
        logger.info(f"Accès à l'équipement Ariston")
        for cle in ["username","password","gateway"]:
            if not cle in acces:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.username:str =  acces["username"]
        self.password:str = acces["password"]
        self.gateway:str = acces["gateway"]
        self.equipt = ariston.hello(self.username,self.password,self.gateway,language_tag='fr-FR')

    def charger_profil_temperature(self) -> float:
        """
        Récupere le profil moyen d'utisation de l'eau chaude.
        :return: le cumul de demande d'énergie en écart de température
        """
        logger.debug(f"Ariston - Chargement du profil de température")
        vitesse_chauffe:float = self.puissance_max * self.periode_suivi / self.capacite / EnergieParDegreLitre / SecondesParHeure
        self.profil_temperature = self.stockage.obtenir_profil_eau_chaude(vitesse_chauffe)
        cumul_ecarts:float = 0.0
        for heure, ecart_temp in self.profil_temperature:
            cumul_ecarts += ecart_temp
        self.demande_energie = -cumul_ecarts * self.puissance_max * EnergieParDegreLitre * self.capacite / SecondesParHeure
        return cumul_ecarts

    def estimer_demande(self, datation:int) -> float:
        """
        Modifie la consigne de temperature avec les écarts de température planifiés
        Détermine l'énergie nécessaire pour chauffer l'eau à la température
        Déclenche périodiquement le rafraichissement de l'état du chauffe-eau
        :param datation: Heure courante
        :return: l'énergie demandée par le chauffe-eau
        """
        self.semaphore.acquire()
        if len(self.planifications) > 0 :
            # Récupérer la temperature planifiée
            periode = datation % SecondesParJour // SecondesParQuartHeure * SecondesParQuartHeure
            ecart_temperature = self.planifications[periode].ecart_consigne
            temperature_jour = self.temperature_min - ecart_temperature
            if temperature_jour > self.temperature_max:
                temperature_jour = self.temperature_max
            # Détecter les changements de température planifiée
            if ecart_temperature < 0.0 and temperature_jour != self.temperature_jour:
                self.temperature_jour = temperature_jour
                logger.info(f"{__class__.__name__} : nouvelle consigne: {self.temperature_jour}°C")
                # Transmettre la nouvelle consigne de température
                if self.temperature_jour != self.temperature_consigne and self.temperature_jour > self.temperature_min:
                    self.datation_consigne = datation
                    try:
                        action = Equipement.Action('temperature_consigne', self.temperature_jour)
                        self.queue.put(action)
                    except Full as erreur:
                        logger.exception(f"Ariston - La file de l'équipement est pleine - {erreur}")
        self.semaphore.release()
        return self.demande_energie

    def verifier_consommation(self, puissance: float, datation:int) -> float:
        """
        Compense le retard d'actualisation de la puissance consommée.
        Demande le rafraichissement de l'état
        :param datation:
        :param puissance: puissance à répartir entre les équipements
        :return: puissance restant à répartir
        """
        self.semaphore.acquire()
        # Détecter l'arrêt de la chauffe
        if self.puissance_utilisee > puissance:
            if self.en_fonctionnement:
                self.puissance_utilisee = 0.0
        # Détecter le lancement de la chauffe
        else:
            if not self.en_fonctionnement and datation - self.datation_consigne >= self.periode_suivi:
                self.datation_consigne = datation
                try:
                    action = Equipement.Action('suivi', datation)
                    self.queue.put(action)
                except Full as erreur:
                    logger.exception(f"Ariston - La file de l'équipement est pleine - {erreur}")
        # Demander le rafraichissement de l'état
        if datation % self.periode_suivi == 0 and datation - self.datation_consigne >= self.periode_suivi:
            try:
                action = Equipement.Action('suivi', datation)
                self.queue.put(action)
            except Full as erreur:
                logger.exception(f"Ariston - La file de l'équipement est pleine - {erreur}")
        self.semaphore.release()
        return puissance - self.puissance_utilisee

    def reserver_energie(self, energies:List[Energie], solaire_pur:bool) -> None:
        """
        Détermine la demande d'énergie du chauffe-eau sur 24h avec prise en compte du changement de jour
        Planifie l'utilisation de l'énergie par le chauffe-eau
        Détermine les écarts de consigne nécessaires pour maintenir l'eau chaude au-dessus de la température minimal

        :param energies: Energie estimée par quart d'heure
        :param solaire_pur: True : réserver uniquement l'énergie solaire
        """
        logger.debug(f"Ariston - {__class__.__name__} : Planification de l'énergie")
        self.semaphore.acquire()
        self.planifications.clear()
        # Définir l'énergie disponible par période
        for energie in energies:
            planification = EquipementAriston.Planification(0.0, energie.solaire)
            if not solaire_pur:
                planification.energie_disponible += energie.heures_creuses
            self.planifications[energie.heure] = planification
        # Condenser le profil de temperature sur la periode de l'énergie
        for heure, ecart_temp in self.profil_temperature:
            periode = heure // SecondesParQuartHeure * SecondesParQuartHeure
            self.planifications[periode].ecart_consigne += ecart_temp
        # Etablir la planification en remontant le temps
        vitesse_chauffe:float = self.puissance_max / self.capacite / EnergieParDegreLitre / QuartHeureParHeure
        cumul_ecarts:float = 0.0
        demande:float = 0.0
        i = len(self.planifications)
        for retro_planif in reversed(list(self.planifications.values())):
            i -= 1
            cumul_ecarts += retro_planif.ecart_consigne
            demande += -floor(retro_planif.ecart_consigne) * self.capacite * EnergieParDegreLitre
            # Rechercher la puissance nécessaire au chauffe-eau
            if retro_planif.energie_disponible > self.puissance_demarrage / QuartHeureParHeure and cumul_ecarts < -1.0:
                # Regrouper les demandes d'énergie sur les périodes où l'énergie est suffisamment disponible
                retro_planif.ecart_consigne = floor(cumul_ecarts)
                # Planifier l'utilisation de l'energie disponible
                energie_disponible = retro_planif.energie_disponible - energies[i].planifiee
                if demande > energie_disponible:
                    energies[i].planifiee += energie_disponible
                    demande -= energie_disponible
                else:
                    energies[i].planifiee += demande
                    demande = 0.0
                    cumul_ecarts = 0.0
            else:
                # Effacer les demandes d'énergie regroupées
                retro_planif.ecart_consigne = 0.0
        # Reboucler la planification sur le changement de jour
        if cumul_ecarts < 0.0:
            i = len(self.planifications)
            # Rechercher la dernière période d'energie de la journée
            for retro_planif in reversed(list(self.planifications.values())):
                i -= 1
                # Planifier l'utilisation d'énergie en fin de journée
                if retro_planif.energie_disponible > self.puissance_max / QuartHeureParHeure:
                    retro_planif.ecart_consigne += floor(cumul_ecarts)
                    energie_disponible = retro_planif.energie_disponible - energies[i].planifiee
                    # Etaler l'utilisation de l'énergie disponible
                    if demande > energie_disponible:
                        energies[i].planifiee += energie_disponible
                        demande -= energie_disponible
                    else:
                        energies[i].planifiee += demande
                        break
        logger.debug(f"Ariston - planification eau-chaude disponible : {self.planifications}")
        self.semaphore.release()

    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        """
        Vérifie si le chauffe-eau consomme de l'énergie
        Réduit la consigne du chauffe-eau pour libérer de la puissance
        :param datation:
        :param puissance_disponible: négative lorsque l'installation est en surcharge
        :param mode_energie: Mode d'énergie à prendre en compte
        :return: la puissance libérée par le chauffe-eau
        """
        puissance_liberee = super().reduire_puissance(puissance_disponible, datation, mode_energie)
        try:
            self.semaphore.acquire()
            if (puissance_liberee > 0.0 or mode_energie == ModeEnergie.Minimal) and self.temperature_consigne > self.temperature_min:
                self.datation_consigne = datation
                try:
                    action = Equipement.Action('temperature_consigne',self.temperature_min)
                    self.queue.put(action)
                except Full as erreur:
                    logger.exception(f"Ariston - La file de l'équipement est pleine - {erreur}")
            else:
                puissance_liberee = 0.0
        except Exception as e:
            logger.error(f"{__class__}.{__name__} : {e}")
        finally:
            self.semaphore.release()
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        """
        Vérifie si le chauffe-eau peut consommer de l'énergie
        Augmente la consigne du chauffe-eau pour réserver, si nécessaire, la puissance disponible
        :param datation:
        :param puissance_disponible: positive lorsque le chauffe-eau peut en prélever
        :param mode_energie: Mode d'énergie à prendre en compte
        :return: la puissance réservée par le chauffe-eau
        """
        puissance_reservable:float = 0.0
        if datation - self.datation_consigne >= self.periode_suivi:
            puissance_reservable = super().augmenter_puissance(puissance_disponible, datation, mode_energie)
            try:
                self.semaphore.acquire()
                if puissance_reservable > 0.0 and self.temperature_consigne < self.temperature_jour:
                    self.datation_consigne = datation
                    action = Equipement.Action('temperature_consigne',self.temperature_jour)
                    self.queue.put(action)
            except Full as erreur:
                logger.exception(f"Ariston - La file de l'équipement est pleine - {erreur}")
            except Exception as e:
                logger.error(f"{__class__}.{__name__} : {e}")
            finally:
                self.semaphore.release()
        return puissance_reservable

    def run(self) -> None:
        """
        Tache de contrôle du chauffe-eau
        Boucle sur la réception d'action à effectuer : modification de la consigne applicable, récupération de l'état
        Diffuse l'état effectif du chauffe-eau
        Récupère quotidiennement le profil moyen d'utilisation de l'eau chaude
        """
        logger.info("Lancement de la tache de l'equipement Ariston")
        self.charger_profil_temperature()
        # Initier le suivi du chauffe-eau
        datation:int = int(dt.now(timezone.utc).timestamp()) // self.periode_suivi * self.periode_suivi
        self.estimer_demande(datation)
        try:
            while not self.arret.is_set():
                try:
                    action:Equipement.Action = self.queue.get()
                    self.semaphore.acquire()
                    match action.commande:
                        case 'temperature_consigne':
                            logger.info(f"{__class__.__name__} : consigne température = {action.valeur}°C")
                            self.equipt.api.set_evo_temperature(self.gateway,round(float(action.valeur), 0))
                        case 'mode':
                            logger.info(f"{__class__.__name__} : mode = {action.valeur}")
                            if not self.equipt.water_heater_mode_value == LuxPlantMode.BOOST:
                                self.equipt.api.set_evo_mode(self.gateway,action.valeur)
                        case 'suivi':
                            datation = int(action.valeur)
                    self.equipt.update_state()
                    self.temperature_eau = copy.deepcopy(self.equipt.water_heater_current_temperature)
                    en_fonctionnement = copy.deepcopy(self.equipt.is_heating)
                    self.temperature_consigne = copy.deepcopy(self.equipt.water_heater_target_temperature)
                    if en_fonctionnement != self.en_fonctionnement:
                        self.en_fonctionnement = en_fonctionnement
                        logger.info(f"{__class__.__name__} : en fonction = {self.en_fonctionnement}, température = {self.temperature_eau}°C")
                    if self.en_fonctionnement:
                        self.puissance_utilisee = self.puissance_max
                    else:
                        self.puissance_utilisee = 0.0
                    # Diffuser l'état du chauffe-eau
                    chauffe_eau = ChauffeEau(datation, self.temperature_consigne, self.temperature_eau, self.en_fonctionnement)
                    for client in self.clients:
                        client.queue.put(chauffe_eau)
                    if datation % SecondesParJour == 0:
                        # Limiter  la période d'analyse de la demande
                        anciennete = dt.fromtimestamp(datation) - timedelta(days=self.periode_analyse)
                        self.stockage.tronquer_chauffe_eau(int(anciennete.timestamp()))
                        # Charger le profil de température d'utilisation de l'eau chaude
                        logger.info("Renouvellement du profil de température ECS")
                        self.charger_profil_temperature()
                except Full as erreur:
                    logger.exception(f"Ariston - La file du client {client.name} est pleine - {erreur}")
                except Exception as e:
                    logger.error(f"Equipement Ariston : {e}")
                finally:
                    self.semaphore.release()
        except:
            self.equipt.api.set_evo_temperature(self.gateway,self.temperature_min)
            logger.info("Equipement Ariston arrêté")

    def lire_etat(self) -> Dict[str, Any]:
        super().lire_etat()
        self.etat["Température eau"] = f"{self.temperature_eau} °C"
        self.etat["Température consigne"] = f"{self.temperature_consigne} °C"
        return self.etat

    def lire_profil_eau_chaude(self) -> Dict[int, float]:
        return {datation: self.temperature_min-planification.ecart_consigne for (datation,planification) in self.planifications.items()}


class EtatCable(Enum):
    Indefini = None
    Inconnu = 0
    Deverrouille = 1
    EchecDeverrouillage = 2
    Verrouille = 3
    EchecVerrouillage = 4
    HorsTension = 5

    def __str__(self):
        match self.value:
            case None | 0:
                return "Inconnu"
            case 1:
                return "Déverrouillé"
            case 2:
                return "Echec du déverrouillage"
            case 3:
                return "Verrouillé"
            case 4:
                return "Echec du verrouiilage"
            case 5:
                return "Hors tension"


class EquipementWattpilotFlex(EquipementMultiNiveaux):
    CourantMax = 32
    _singleton = None
    # Fonction de désabonnement à la 'callback' de Wattpilot
    _liberer = None

    def ___new___(cls):
        if cls._singleton is None:
            cls._singleton = super().___new___(cls)
        return cls._singleton

    def __init__(self):
        super().__init__(4)
        self.semaphore = Semaphore()
        self.adresse_ip:str = ""
        self.password:str = ""
        self.courant_min:int = 0
        self.courant_max:int = 0
        self.priorite = 0
        self._boucle = None
        self.etat_cable:EtatCable = EtatCable.Inconnu
        self.etat_charge:CarStatus = CarStatus.NO_CAR
        self.mode:LoadMode = LoadMode.DEFAULT
        self.courant:int = 0
        self.equipement = None

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info(f"Configuration de l'équipement Wattpilot Flex")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","courant_min", "courant_max","priorite"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)
        self.nom = valeurs["nom"]
        self.priorite = int(valeurs["priorite"])

    def changer_valeur(self, element, valeur_str) -> str|None:
        message:str|None = None
        match element:
            case "nom":
                self.nom = valeur_str
            case "courant_min":
                self.courant_min = int(valeur_str)
                message = self.changer_niveaux_puissance()
            case "courant_max":
                self.courant_max = int(valeur_str)
                message = self.changer_niveaux_puissance()
            case "priorite":
                self.priorite = int(valeur_str)
        return message

    def changer_niveaux_puissance(self) -> str | None:
        message:str|None = None
        if self.courant_min and self.courant_max:
            if self.courant_max >= self.courant_min and self.courant_max <= EquipementWattpilotFlex.CourantMax:
                self.niveaux_puissance = [courant * TensionSecteur for courant in range (self.courant_min, self.courant_max + 1)]
                self.puissance_max = max(self.niveaux_puissance)
            else:
                message = f"le courant_max doit être compris entre {self.courant_min} et {EquipementWattpilotFlex.CourantMax} A"
        return message

    def acceder(self, acces:Dict[str,Any]) -> None:
        logger.info(f"Accès à l'équipement Wattpilot Flex")
        for cle in ["adresse_ip","password"]:
            if not cle in acces:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.adresse_ip = acces["adresse_ip"]
        self.password = acces["password"]
        self.equipement = Wattpilot(self.adresse_ip, self.password)

    def estimer_demande(self, datation:int) -> float:
        self.semaphore.acquire()
        demande:float = 0.0
        if self.equipement.car_connected and self.equipement.car_state in (CarStatus.READY, CarStatus.CHARGING):
            demande = self.puissance_max*0
        self.semaphore.release()
        return demande

    def verifier_consommation(self, puissance: float, datation:int) -> float:
        self.semaphore.acquire()
        if self.equipement.connected:
            # Maintenir la connexion hors charge
            try:
                self.queue.put(Equipement.Action("ct", "Délesteur"))
            except Full as erreur:
                logger.exception(f"Wattpilot Flex - la file de l'équipement est pleine - {erreur}")
            # Mettre jour les infos de l'équipement
            self.courant = self.equipement.current
            if self.equipement.car_connected:
                self.etat_charge = CarStatus(self.equipement.car_connected)
            self.en_fonctionnement = (self.etat_charge == CarStatus.CHARGING)
            self.puissance_utilisee = self.equipement.power * WattsParKiloWatt
            if self.equipement.mode:
                self.mode = LoadMode(self.equipement.mode)
        self.semaphore.release()
        return puissance - self.puissance_utilisee

    def reduire_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        # Libérer toute la puissance pour l'arbitrage de réduction de puissance
        puissance_liberee = self.puissance_reservee
        self.puissance_reservee = 0.0
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        puissance_reservable:float = 0.0
        self.semaphore.acquire()
        if self.mode != LoadMode.NEXTTRIP:
            # Définir le mode de charge en fonction du mode d'énergie
            try:
                match mode_energie:
                    case ModeEnergie.HeureCreuseMajoritaire | ModeEnergie.HeureCreuseEtSolaire:
                        # Basculer en mode Standard lorsque la puissance dépasse le seuil de fonctionnement
                        if self.mode != LoadMode.DEFAULT and puissance_disponible > min(self.niveaux_puissance):
                            self.queue.put(Equipement.Action("mode",LoadMode.DEFAULT))
                            self.queue.put(Equipement.Action("puissance", min(self.niveaux_puissance)))
                    case ModeEnergie.SolaireSeul | ModeEnergie.SolaireMajoritaire:
                        if self.mode != LoadMode.ECO:
                            # Consommer tout le surplus solaire disponible via le mode ECO de l'équipement
                            self.queue.put(Equipement.Action("mode",LoadMode.ECO))
                            self.queue.put(Equipement.Action("puissance", max(self.niveaux_puissance)))
            except Full as erreur:
                logger.exception(f"Wattpilot Flex - La file de l'équipement est pleine - {erreur}")
        # Réguler la puissance consommée lorsque l'équipement est en mode Standard
        if self.etat_charge == CarStatus.CHARGING and self.mode == LoadMode.DEFAULT:
            puissance_reservable = super().augmenter_puissance(puissance_disponible, datation, mode_energie)
            try:
                if self.puissance_reservee > 0.0:
                    # Appliquer la puissance à l'équipement
                    if self.puissance_reservee != self.courant * TensionSecteur:
                        self.queue.put(Equipement.Action("puissance",self.puissance_reservee))
                else:
                    # Basculer en mode ECO, en cas puissance disponible insuffisante
                    self.queue.put(Equipement.Action("mode",LoadMode.ECO))
            except Full as erreur:
                logger.exception(f"Wattpilot Flex - La file de l'équipement est pleine - {erreur}")
        self.semaphore.release()
        return puissance_reservable

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        logger.debug(f'Wattpilot Flex - état:{self.etat}')
        self.semaphore.acquire()
        demande = self.demande_energie
        for energie in energies:
            disponible = energie.solaire - energie.planifiee
            if solaire_pur:
                disponible += energie.heures_creuses
            if disponible < 0.0:
                disponible = 0.0
            if demande > disponible:
                energie.planifiee =+ disponible
                demande -= disponible
            else:
                energie.planifiee =+ demande
                demande = 0.0
                break
        self.semaphore.release()

    def sur_changement(propriete, valeur):
        # self.semaphore.acquire()
        if propriete in ('alw','amp','car','err','lck','fbuf_pAcTotal'):
            logger.info(f"Wattpilot - changement - {propriete}={valeur}")
        if EquipementWattpilotFlex._singleton:
            match propriete:
                case 'alw':
                    EquipementWattpilotFlex._singleton.charge_autorisee = bool(valeur)
                case 'amp':
                    EquipementWattpilotFlex._singleton.courant = int(valeur)
                case 'car':
                    EquipementWattpilotFlex._singleton.etat_charge = CarStatus(valeur)
                case 'lck':
                    EquipementWattpilotFlex._singleton.etat_cable = EtatCable(valeur)
                case 'err':
                    EquipementWattpilotFlex._singleton.erreur = valeur
                case 'fbuf_pAcTotal':
                    if valeur:
                        EquipementWattpilotFlex._singleton.puissance_utilisee = float(valeur)*WattsParKiloWatt
                    else:
                        EquipementWattpilotFlex._singleton.puissance_utilisee = 0.0
        # if self.equipement.mode:
        #     self.mode = LoadMode(self.equipement.mode)
        # self.info = DeviceInfo(self.equipement.)
        # self.semaphore.release()

    async def _connecter(self) -> None:
        try:
            if not self.equipement.connected:
                await self.equipement.connect()
        except AuthenticationError as e:
            logger.error(f"Wattpilot Flex - Erreur d'authentification : {e}")
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Erreur de connexion : {e}")
        finally:
            logger.info(f'Equipement Wattpilot Flex - Connecté:{self.equipement.connected}')

    async def _deconnecter(self) -> None:
        if self.equipement:
            await self.equipement.disconnect()
            logger.info(f'Equipement Wattpilot Flex - Connecté:{self.equipement.connected}')

    async def _changer_mode(self, mode:LoadMode) -> None:
        try:
            await self.equipement.set_mode(mode)
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Connecté : {self.equipement.connected}")
        except Exception as e:
            logger.exception(f"Wattpilot Flex - Changer de mode : {e}")

    async def _changer_courant(self, courant:int) -> None:
        try:
            await self.equipement.set_current(courant)
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Connecté : {self.equipement.connected}")
        except Exception as e:
            logger.exception(f"Wattpilot Flex - Changer le courant : {e}")

    async def _changer_propriete(self, nom:str, valeur:Any) -> None:
        try:
            await self.equipement.set_property(nom, valeur)
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Connecté : {self.equipement.connected}")
        except CommandError as e:
            logger.exception(f"Wattpilot Flex - Commande invalide : {e}")
        except Exception as e:
            logger.exception(f"Wattpilot Flex - Commande : {e}")

    def run(self):
        logger.info(f"Lancement de la tache de l'équipement Wattpilot Flex")
        self._boucle = asyncio.new_event_loop()
        asyncio.set_event_loop(self._boucle)
        try:
            self._boucle.run_until_complete(self._connecter())
            EquipementWattpilotFlex._liberer = self.equipement.on_property_change(EquipementWattpilotFlex.sur_changement)
            while not self.arret.is_set():
                try:
                    action = self.queue.get()
                    logger.debug(f"Equipement Wattpiot - commande:{action}")
                    self.semaphore.acquire()
                    match action.commande:
                        case "mode":
                            logger.info(f"{__class__.__name__} - Mode: {action.valeur.name}")
                            self._boucle.run_until_complete(self._changer_mode(action.valeur))
                        case "puissance":
                            courant:int = floor(action.valeur/TensionSecteur)
                            logger.info(f"{__class__.__name__} - Courant max: {courant}")
                            self._boucle.run_until_complete(self._changer_courant(courant))
                        case _:
                            logger.debug(f"{__class__.__name__} - Propriété {action.commande}={action.valeur}")
                            self._boucle.run_until_complete(self._changer_propriete(action.commande, action.valeur))
                except Empty:
                    continue
                except Exception as e:
                    logger.error(f"Equipement Wattpilot Flex - {e}")
                finally:
                    self.semaphore.release()
        except Exception as e:
            logger.info(f"Equipement Wattpilot Flex - tache arrêtée")
        finally:
            self._boucle.run_until_complete(self._changer_mode(LoadMode.ECO))
            self._boucle.run_until_complete(self._deconnecter())
            self._boucle.close()
            EquipementWattpilotFlex._liberer()
            logger.info(f"Equipement Wattpilot Flex - déconnecté")

    def lire_etat(self) -> Dict[str, str]:
        # self.semaphore.acquire()
        self.etat["Courant max"] = f"{self.courant} A"
        self.etat = super().lire_etat()
        match self.etat_charge:
            case CarStatus.NO_CAR:
                self.etat["Etat"] = 'Pas de voiture'
            case CarStatus.READY:
                self.etat["Etat"] = 'Prêt à charger'
            case CarStatus.CHARGING:
                self.etat["Etat"] = 'Charge en cours'
            case CarStatus.COMPLETE:
                self.etat["Etat"] = 'Charge terminée'
        match self.mode:
            case LoadMode.DEFAULT:
                self.etat["Mode"] = 'Standard'
            case LoadMode.ECO:
                self.etat["Mode"] = 'Surplus PV'
            case LoadMode.NEXTTRIP:
                self.etat["Mode"] = 'Trajet'
        # self.semaphore.release()
        if self.equipement and self.equipement.connected:
            return self.etat
        else:
            return {"Connecté":'Non'}


class Repartiteur(TacheFile):
    def __init__(self, stockage:Stockage):
        super().__init__(0)
        self.stockage = stockage
        # Elements de configuration
        self.nb_panneaux = 0.0
        self.surface_panneau = 0.0
        self.rendement_panneau = 0.0
        self.puissance_crete = 0.0
        self.rendement_surface = 0.0
        self.puissance_onduleur = 0.0
        self.rendement_onduleur = 0.0
        self.consommation_onduleur = 0.0
        self.puissance_abonnement = 0.0
        self.tarif_heures_pleines = 0.0
        self.tarif_heures_creuses = 0.0
        self.tarif_rachat = 0.0
        self.seuil_solaire_seul = 0.0
        self.heures_creuses = []
        self.liste_equipements = ""
        # Attributs de fonctionnement
        self.equipements = []
        self.puissance_installee:float = 0.0
        self.irradiance_moyenne :float = 0.0
        self.periodes_energie:List[PeriodeEnergie] = [PeriodeEnergie(0,SecondesParJour, ModeEnergie.HeureCreuseEtSolaire)]
        self.mode_courant:ModeEnergie = ModeEnergie.Indefini
        self.semaphore = Semaphore()
        self.puissance_utilisee = 0.0
        self.energies:List[Energie] = []
        self.puissances_instantanees:Dict[str,float] = {}
        self.etat_energie:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info("Configuration du répartiteur")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nb_panneaux","surface_panneau","rendement_panneau","puissance_crete", "seuil_solaire_seul","equipements"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str | None:
        message:str|None = None
        match element:
            case "nb_panneaux":
                valeur = int(valeur_str)
                self.nb_panneaux = valeur
                self.changer_rendement_surface()
            case "surface_panneau":
                valeur = float(valeur_str)
                self.surface_panneau = valeur
                self.changer_rendement_surface()
            case "rendement_panneau":
                valeur = float(valeur_str)
                if 0 < valeur < 1.0:
                    self.rendement_panneau = valeur
                    self.changer_rendement_surface()
                else:
                    message = f"Le rendement des panneau doit être compris entre 0.0 et 1.0"
            case "puissance_crete":
                valeur = int(valeur_str)
                self.puissance_crete = valeur
            case "seuil_solaire_seul":
                valeur = float(valeur_str)
                if 0.0 < valeur <= 100.0:
                    self.seuil_solaire_seul = valeur
                    self.changer_rentabilite_heures_creuses()
                else:
                    message = f"Le seuil doit être compris entre 0.0 et 100.0%"
            case "equipements":
                self.liste_equipements = valeur_str
        return message

    def changer_rendement_surface(self ):
        if self.nb_panneaux and self.surface_panneau and self.rendement_panneau:
            self.rendement_surface = self.nb_panneaux * self.surface_panneau * self.rendement_panneau

    def changer_valeur_compteur(self, element, valeur_str) -> str | None:
        message:str|None = None
        match element:
            case "puissance":
                valeur = float(valeur_str)
                self.puissance_abonnement = valeur
            case "tarif_heures_creuses":
                valeur = float(valeur_str)
                self.tarif_heures_creuses = valeur
                self.changer_rentabilite_heures_creuses()
            case "tarif_heures_pleines":
                valeur = float(valeur_str)
                self.tarif_heures_pleines = valeur
            case "tarif_rachat":
                valeur = float(valeur_str)
                self.tarif_rachat = valeur
                self.changer_rentabilite_heures_creuses()
            case "heures_creuses":
                message = self.changer_heures_creuses(valeur_str)
        return message

    def changer_valeur_onduleur(self, element, valeur_str) -> str | None:
        message:str|None = None
        match element:
            case "puissance":
                valeur = float(valeur_str)
                self.puissance_onduleur = valeur
            case "rendement":
                valeur = float(valeur_str)
                if 0.0 < valeur <= 1.0:
                    self.rendement_onduleur = valeur
                    self.changer_rentabilite_heures_creuses()
                else:
                    message = f"Le seuil doit être compris entre 0.0 et 1.0"
            case "consommation":
                valeur = float(valeur_str)
                self.consommation_onduleur = valeur
        return message

    def changer_rentabilite_heures_creuses(self):
        if self.tarif_rachat and self.tarif_heures_creuses and self.seuil_solaire_seul:
            self.heures_creuses_rentables:bool = (self.tarif_rachat / self.tarif_heures_creuses) > self.seuil_solaire_seul/100.0

    def changer_heures_creuses(self, valeur_str:str) -> str | None:
        message:str|None = None
        heures_creuses = []
        try:
            heures_creuses_str = ast.literal_eval(valeur_str)
            for periode_str in heures_creuses_str:
                periode:List[int] = []
                for horaire_str in periode_str:
                    horaire = time.strptime(horaire_str, "%H:%M")
                    periode.append(horaire.tm_hour * SecondesParHeure + horaire.tm_min * SecondesParMinute)
                heures_creuses.append(periode)
        except ValueError as erreur:
            message = f"Format non conforme au modèle"
        periode_precedente = None
        for periode in heures_creuses:
            if periode_precedente and periode_precedente[1] > periode[0] :
                message = f"Les périodes d'heures creuses ne doivent pas se chevaucher"
                break
            periode_precedente = periode
        if not message:
            self.heures_creuses = heures_creuses
        return message

    def changer_valeur_equipement(self, nom_equipement, element:str, valeur_str:str) -> str | None:
        for equipement in self.equipements:
            if isinstance(equipement, EquipementsNonPilotes) and nom_equipement == "consommation de fond":
                equipement.changer_valeur(element, valeur_str)
                break
            elif isinstance(equipement, EquipementAriston) and nom_equipement == "ariston":
                equipement.changer_valeur(element, valeur_str)
                break
            elif isinstance(equipement, EquipementWattpilotFlex) and nom_equipement == "wattpilot":
                equipement.changer_valeur(element, valeur_str)
                break

    def ajouter_compteur(self, configurations:Dict[str,Dict[str,str]]) -> None:
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["puissance","tarif_heures_creuses", "tarif_heures_pleines", "tarif_rachat", "heures_creuses"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur_compteur(element, valeur_str)
        self.heures_creuses_rentables:bool = (self.tarif_rachat / self.tarif_heures_creuses) > self.seuil_solaire_seul

    def ajouter_onduleur(self, configurations:Dict[str,Dict[str,str]]) -> None:
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["puissance","rendement","consommation"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur_onduleur(element, valeur_str)

    def ajouter_equipements(self, configuration: Dict[str, Dict[str, str]], acces: Dict[str, Dict[str, str]], clients: List[TacheFile]) -> None:
        # Liste des équipements pilotés
        equipements = []
        for nom_equipement in ast.literal_eval(self.liste_equipements):
            equipement = None
            match nom_equipement:
                case 'consommation de fond':
                    equipement = EquipementsNonPilotes()
                case 'ariston':
                    equipement = EquipementAriston(self.stockage)
                case 'wattpilot':
                    equipement = EquipementWattpilotFlex()
                case _:
                    logger.fatal(f"{__class__.__name__} - équipement non implémenté : {nom_equipement}")
                    break
            if equipement:
                equipement.configurer(configuration[nom_equipement])
                if nom_equipement in acces:
                    equipement.acceder(acces[nom_equipement])
                equipement.abonner(clients)
                equipements.append(equipement)
        self.equipements = sorted(equipements, key=attrgetter('priorite'))

    def lire_puissances_installees(self) -> Dict[str, float]:
        puissances = {}
        for equipement in self.equipements:
            puissances[equipement.nom] = equipement.puissance_max
        return puissances

    def lire_profil_eau_chaude(self) -> Dict[int, float]:
        for equipement in self.equipements:
            if isinstance(equipement, EquipementAriston):
                return equipement.lire_profil_eau_chaude()
        else:
            return {}

    def lancer(self) -> None:
        logger.info("Lancement du répartiteur")
        for equipement in self.equipements:
            self.puissance_installee += equipement.puissance_max
            equipement.start()
        self.start()

    def arreter(self) -> None:
        super().arreter()
        for equipement in self.equipements:
            equipement.arreter()
            equipement.join(1)

    def run(self) -> None:
        logger.info("Lancement de la tache du répartiteur")
        while not self.arret.is_set():
            try:
                donnees = self.queue.get()
                self.semaphore.acquire()
                match type(donnees).__name__:
                    case Puissances.__name__:
                        self.repartir(donnees)
                    case list.__name__:
                        # Planifier l'utilisation de l'énergie
                        previsions:List[Prevision] = copy.deepcopy(donnees)
                        if len(previsions) > DureePrevisionPassee:
                            self.estimer_production(previsions)
                            if len(self.energies) > 0:
                                self.planifier()
            except Exception as e:
                logger.error(f"Tache Répartiteur : {e}")
            finally:
                self.semaphore.release()
        logger.info("Tache répartiteur arrêtée")

    def evaluer_disponibilite(self, puissance:Puissances) -> float:
        # La puissance disponible est négative en cas de surconsommation par rapport à la planification
        puissance_disponible:float = 0.0
        if puissance.compteur > self.puissance_abonnement:
            puissance_disponible = self.puissance_abonnement - puissance.compteur
        else:
            mode_energie:ModeEnergie = ModeEnergie.Minimal
            for periode_energie in self.periodes_energie:
                if periode_energie.debut <= puissance.datation % SecondesParJour < periode_energie.fin:
                    mode_energie = periode_energie.mode_energie
                    break
            match mode_energie:
                case ModeEnergie.SolaireSeul:
                    # En solaire pur les équipements ne doivent pas puisser sur le reseau
                    puissance_disponible = -puissance.compteur
                case ModeEnergie.SolaireMajoritaire:
                    puissance_disponible = puissance.onduleur - puissance.compteur
                case ModeEnergie.HeureCreuseEtSolaire:
                    if puissance.compteur > 0.0:
                        puissance_disponible = self.puissance_abonnement - puissance.compteur
                    else:
                        puissance_disponible = self.puissance_abonnement + puissance.onduleur + puissance.compteur
                case ModeEnergie.HeureCreuseMajoritaire:
                    puissance_disponible = self.puissance_abonnement - puissance.compteur
                case ModeEnergie.Minimal:
                    puissance_disponible = 0.0
            if not self.mode_courant == mode_energie:
                self.mode_courant = mode_energie
                logger.info(f"Mode énergie : {mode_energie}, puissances compteur : {puissance.compteur} / onduleur : {puissance.onduleur}" )
                self.etat_energie["Mode énergie"] = f"{mode_energie}"
        return puissance_disponible

    def repartir(self, puissance:Puissances) -> None:
        # Déterminer la puissance consommée instantannée
        logger.debug(f"Repartir : {puissance}")
        puissance_verifiee = puissance.onduleur + puissance.compteur
        self.puissance_utilisee = 0.0
        for equipement in sorted(self.equipements, key=attrgetter('priorite'), reverse=True):
            puissance_verifiee = equipement.verifier_consommation(puissance_verifiee, puissance.datation)
            self.puissances_instantanees[equipement.nom]= equipement.puissance_utilisee
            self.puissance_utilisee += equipement.puissance_utilisee
            equipement.estimer_demande(puissance.datation)
        # Déterminer si la puissance consommée dépasse la puissance planifiée
        puissance_disponible = self.evaluer_disponibilite(puissance)
        # Reduire la puissance des équipements les moins prioritaires
        for equipement in sorted(self.equipements, key=attrgetter('priorite'), reverse=True):
            puissance_disponible += equipement.reduire_puissance(puissance_disponible, puissance.datation,
                                                                 self.mode_courant)
        # Augmenter la puissance des équipements les plus prioritaires
        for equipement in self.equipements:
            puissance_disponible -= equipement.augmenter_puissance(puissance_disponible, puissance.datation,
                                                                   self.mode_courant)
            self.puissances_instantanees[equipement.nom] = equipement.puissance_utilisee

    def estimer_production(self, previsions:List[Prevision]) -> None:
        """
        Estime la production d'énergie à partir des prévisions météo et de la configuration de l'installation

        :param previsions: Liste des previsions météo par 1/4 h (pour le quart d'heure précédant)
        :returns: Liste de l'énergie solaire estimée par 1/4 h et de l'énergie disponible par abonnement
        """
        energies:Dict[int, Energie] = {}
        logger.debug(f"Estimer production: {previsions}")
        maintenant = dt.now(timezone.utc).timestamp()
        # Calculer l'irradiance moyenne sur les prévisions futures
        irradiance_moyenne = 0.0
        duree_prevision = (len(previsions) - DureePrevisionPassee) / QuartHeureParHeure
        for index in range(DureePrevisionPassee, len(previsions)):
            irradiance_moyenne += previsions[index].irradiance
        irradiance_moyenne /= (len(previsions) - DureePrevisionPassee)
        logger.info(f"Energie solaire estimée sur {duree_prevision}h : {round(irradiance_moyenne * self.rendement_surface * duree_prevision)} Wh")
        # Mémoriser la prévision moyenne d'irradiance en début de journée
        if duree_prevision == HeuresParJour:
            self.irradiance_moyenne = irradiance_moyenne

        # Estimer la production
        for prevision in previsions:
            # Ignorer les prévisions passées
            if prevision.datation >= maintenant - SecondesParQuartHeure:
                # Plafonner la puissance solaire avec la puissance de l'onduleur
                puissance = prevision.irradiance * self.rendement_surface
                if puissance > self.puissance_onduleur:
                    puissance = self.puissance_onduleur
                # Prendre en compte le fonctionnement de l'onduleur
                if puissance > self.consommation_onduleur:
                    puissance -= self.consommation_onduleur
                else:
                    puissance = 0.0
                puissance *= self.rendement_onduleur
                # Recaler les previsions début d'interval (elles sont calculées en fin d'interval)
                datation = (prevision.datation - SecondesParQuartHeure) % SecondesParJour
                # Tronquer la date des prévisions, convertir la puissance en energie par période
                energie = Energie(datation, puissance / QuartHeureParHeure, 0.0, 0.0)
                energies[energie.heure] = energie
        energie_estimee = round(sum(energie.solaire for energie in energies.values()))
        self.etat_energie[f"Energie estimée sur {duree_prevision}h"] = f"{energie_estimee} Wh"
        logger.info(f"Energie solaire AC sur {duree_prevision}h : {energie_estimee} Wh")

        tranche_heure_creuse = self.puissance_abonnement / QuartHeureParHeure
        minuit = dt.now().replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=tz.tzlocal())
        for periode in self.heures_creuses:
            for heure_creuse in range(periode[0], periode[1], SecondesParQuartHeure):
                # Convertir les heures creuses en UTC
                heure_creuse_locale = minuit + timedelta(seconds=heure_creuse)
                heure_creuse_utc = heure_creuse_locale.astimezone(tz.tzutc())
                horaire_utc = heure_creuse_utc.timestamp() % SecondesParJour
                # Aligner les periodes heures creuses avec les périodes de prévision
                horaire_utc = (int(horaire_utc) // SecondesParQuartHeure) * SecondesParQuartHeure
                if horaire_utc in energies:
                    # Ajouter l'énergie de l'abonnement à l'énergie solaire en periode solaire
                    energies[horaire_utc].heures_creuses = tranche_heure_creuse
                else:
                    # Ajouter les plages d'heure creuse hors période solaire
                    energies[horaire_utc] = Energie(horaire_utc, 0.0, tranche_heure_creuse, 0.0)
        self.energies = sorted(list(energies.values()), key=attrgetter('heure'))

    def planifier(self) -> None:
        """
        Planifie l'alimentation des équipements pilotés en fonction de la demande des équipements, de la prévision de production et des heures creuses

        Privilégie l'utilisation de la production solaire.
        Combine l'utilisation de la production solaire avec le réseau en cas d'ensoleillement insuffisant
        Privilégie l'utilisation du réseau en heures creuses

        """
        energie_planifiee: float = 0.0
        energie_demandee:float = sum(equipement.demande_energie for equipement in self.equipements)
        logger.debug(f"Répartiteur - énergie demandée : {energie_demandee} Wh")
        if self.heures_creuses_rentables:
            # Simuler l'utilisation de l'énergie solaire par les equipements
            for equipement in self.equipements:
                equipement.reserver_energie(self.energies, True)
            energie_planifiee = sum(energie.planifiee for energie in self.energies)
        # Vérifier si la demande est couverte par la production estimée
        if energie_demandee < energie_planifiee:
            # Planifier la consommation de l'énergie uniquement sur la production solaire
            self.planifier_periodes(ModeEnergie.SolaireSeul, ModeEnergie.Minimal)
        # Vérifier que la demande est couverte par la production majorée
        elif energie_planifiee * self.tarif_heures_pleines / self.tarif_rachat >  energie_demandee:
            # PLanifier la consommation de l'énergie sur production solaire avec débordement sur l'abonnement
            self.planifier_periodes(ModeEnergie.SolaireMajoritaire, ModeEnergie.Minimal)
        else:
            # Re-simuler l'utilisation de l'énergie par les équipements avec le soutien de l'abonnement en heures creuses
            for energie in self.energies:
                energie.planifiee = 0.0
            for equipement in self.equipements:
                equipement.reserver_energie(self.energies, False)
            # Vérifier que la demande est couverte avec l'apport des heures creuses
            energie_planifiee = sum(energie.planifiee for energie in self.energies)
            if energie_planifiee > energie_demandee:
                # Planifier la consommation d'énergie uniquement en solaire et en heures creuses
                self.planifier_periodes(ModeEnergie.HeureCreuseEtSolaire, ModeEnergie.Minimal)
            else:
                # PLanifier la consommation de l'énergie majoritairement en solaire et heures creuses
                self.planifier_periodes(ModeEnergie.HeureCreuseEtSolaire, ModeEnergie.HeureCreuseMajoritaire)
        logger.debug(f"Periodes energie : {self.periodes_energie}")
        logger.info(f"Energie - demandée : {round(energie_demandee)} Wh, planifiée : {round(energie_planifiee)} Wh")
        self.etat_energie["Energie demandée"] = f"{round(energie_demandee)} Wh"


    def planifier_periodes(self, mode_normal: ModeEnergie, mode_reduit: ModeEnergie) -> None:
        """
        Définit les périodes de la planification en fonction des modes définis par l'évaluation de la demande
        :param mode_normal: Mode d'énergie normal déduit de l'évaluation de la demande
        :param mode_reduit: Mode d'énergie réduite déduit de l'évaluation de la demande
        """
        self.periodes_energie.clear()
        precedant:Energie|None = None
        periode_energie:PeriodeEnergie = None
        for energie in self.energies:
            # Définir les périodes sur les changements planifiés
            if precedant and energie.est_fusionable(precedant):
                periode_energie.etendre(energie.heure, SecondesParQuartHeure)
            else:
                # Définir le mode d'énergie de la période
                mode_periode = energie.definir_mode(mode_normal, mode_reduit)
                periode_energie = PeriodeEnergie(energie.heure, energie.heure + SecondesParQuartHeure, mode_periode)
                self.periodes_energie.append(periode_energie)
            precedant = energie
        minuit = dt.now().replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=tz.tzlocal())
        bornes_utc:List[int] = []
        for plage in self.heures_creuses:
            for heure_creuse in plage:
                # Convertir les heures creuses en UTC
                heure_creuse_locale = minuit + timedelta(seconds=heure_creuse)
                heure_creuse_utc = heure_creuse_locale.astimezone(tz.tzutc())
                borne_utc:int = heure_creuse_utc.timestamp() % SecondesParJour
                bornes_utc.append(borne_utc)
        bornes_utc = sorted(bornes_utc)
        # Caler les periodes sur les plages d'heures creuses
        i = 0
        j = 0
        while i < len(self.periodes_energie) and j < len(bornes_utc):
            precedance = self.periodes_energie[i].aligner(bornes_utc[j], SecondesParQuartHeure)
            # La limite d'heure creuse est après la période
            if precedance > 0:
                i+=1
            # La limite d'heure creuse est avant la période
            elif precedance < 0:
                j+=1
            # La limite d'heure creuse est incluse dans la période
            else:
                i+=1
                j+=1

    def lire_energies_estimees(self) -> Dict[int, float]:
        return {energie.heure: round(energie.solaire) for energie in self.energies}

    def lire_puissances_planifiees(self) -> Dict[int, float]:
        return {energie.heure: round(energie.planifiee*QuartHeureParHeure) for energie in self.energies}

    def lire_energies_planifiees(self) -> Dict[int, float]:
        return {energie.heure: round(energie.planifiee) for energie in self.energies}

    def lire_etat(self):
        etat = {}
        for equipement in self.equipements:
            etat[equipement.nom] = equipement.lire_etat()
        return etat


class SuiviPuissance(TacheFile):
    """
    Regroupe les relevés de puissnce du compteur et de l'onduleur par période, puis les diffuse
    """
    def __init__(self):
        super().__init__(2)
        self.periode_suivi = 0
        self.semaphore = Semaphore()
        self.puissance = Puissances()
        self.complet:bool = False

    def run(self) -> None:
        """
        Regroupe les relevés de puissance indépendamment de leur ordre de réception
        """
        logger.info("Lancement de la tache de suivi de la puissance")
        while not self.arret.is_set():
            try:
                donnee = self.queue.get()
                if donnee.datation % self.periode_suivi == 0:
                    self.semaphore.acquire()
                    # Filtrage de l'origine de la donnée
                    match type(donnee).__name__:
                        case ReleveCompteur.__name__:
                            releve:ReleveCompteur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.puissance.datation:
                                # Completer le regroupment avec le relevé du compteur
                                self.puissance.compteur = releve.puissance
                                self.complet = True
                            else:
                                # Initier le regroupement de la période
                                self.puissance = Puissances(releve.datation, 0.0, releve.puissance)
                                self.complet = False
                        case ReleveOnduleur.__name__:
                            releve:ReleveOnduleur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.puissance.datation:
                                # Compléter le regroupement avec le relevé de l'onduleur
                                self.puissance.onduleur = releve.puissance
                                self.complet = True
                            else:
                                # Initier le regroupement de la période
                                self.puissance = Puissances(releve.datation, releve.puissance, 0.0)
                                self.complet = False
                    if self.complet:
                        # Diffuser les puissances relevées
                        for client in self.clients:
                            try:
                                client.queue.put(self.puissance)
                            except Full as erreur:
                                logger.exception(f"SuiviPuissance - La file du client {client.name} est pleine - {erreur}")
                    self.semaphore.release()
            except Exception as e:
                logger.error(f"Tache puissance : {e}")
        logger.info("Tache puissance arrêtée")


class SuiviEnergie(TacheFile):
    """
    Regroupe les relevés d'énergie du compteur et de l'onduleur par période, puis les diffuse
    """
    def __init__(self):
        super().__init__(2)
        self.periode_suivi = 0
        self.semaphore = Semaphore()
        self.cumul_h0 = Cumuls()
        self.cumul = Cumuls()
        self.complet:bool = False
        self.derniers_cumuls:List[Cumuls] = []

    def run(self) -> None:
        """
        Regroupe les relevés d'énergie indépendamment de leur ordre de réception
        """
        logger.info("Lancement de la tache de suivi de l'energie")
        while not self.arret.is_set():
            try:
                donnee = self.queue.get()
                if donnee.datation % self.periode_suivi == 0:
                    self.semaphore.acquire()
                    # Filtrage de l'origine de la donnée
                    match type(donnee).__name__:
                        case ReleveCompteur.__name__:
                            releve:ReleveCompteur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.cumul.datation:
                                # Compléter les cumuls avec le compteur
                                self.cumul.prelevee = releve.cumul_consomme
                                self.cumul.injectee = releve.cumul_injecte
                                self.complet = True
                            else:
                                # Initier le cumul de la période
                                self.cumul = Cumuls(releve.datation, 0.0, releve.cumul_consomme, releve.cumul_injecte)
                                self.complet = False
                        case ReleveOnduleur.__name__:
                            releve:ReleveOnduleur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.cumul.datation:
                                # Compléter les cumuls avec l'onduleur
                                self.cumul.produite = releve.cumul_energie
                                self.complet = True
                            else:
                                # Initier le cumul de la période
                                self.cumul = Cumuls(releve.datation, releve.cumul_energie, 0.0, 0.0)
                                self.complet = False
                    if self.complet:
                        # Diffuser les cumuls d'énergie
                        for client in self.clients:
                            try:
                                client.queue.put(self.cumul)
                            except Full as erreur:
                                logger.exception(f"SuiviEnergie - La file du client {client.name} est pleine - {erreur}")
                        # Mémoriser les derniers cumuls
                        self.derniers_cumuls.append(self.cumul)
                        while len(self.derniers_cumuls) > DureePrevisionPassee+1:
                            self.derniers_cumuls.pop(0)
                        # Mémoriser de décompte d'énergie en début de journée
                        if self.cumul.datation % SecondesParJour == 0:
                            self.cumul_0h = self.cumul
                    self.semaphore.release()
            except Exception as e:
                logger.error(f"Tache de suivi de l'énergie : {e}")
        logger.info("Tache énergie arrêtée")

    def lire_energie_jour(self) -> Dict[str, float]:
        self.semaphore.acquire()
        energie = self.cumul - self.cumul_0h
        logger.debug(f"Suivi energie - instantanée : {energie}")
        self.semaphore.release()
        return asdict(energie)

    def lire_dernieres_energies(self) -> List[Cumuls]:
        self.semaphore.acquire()
        cumuls_0 = None
        energies:List[Cumuls] = []
        for cumuls in self.derniers_cumuls:
            if cumuls_0 is None:
                cumuls_0 = cumuls
            else:
                energies.append(cumuls-cumuls_0)
                cumuls_0 = cumuls
        self.semaphore.release()
        return energies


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

# Lancer l'API REST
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
    compteur.configurer(configuration["compteur"])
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
    message:str|None = None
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
        reponse = {'état': True, 'message': ''}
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