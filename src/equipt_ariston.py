import copy
import logging
from dataclasses import dataclass
from datetime import datetime as dt, timezone, timedelta
from math import floor
from queue import Full
from threading import Semaphore
from typing import List, Dict, Any

import ariston
from ariston.const import LuxPlantMode

from constantes import EnergieParDegreLitre, SecondesParHeure, SecondesParJour, SecondesParQuartHeure, \
    QuartHeureParHeure
from energie import Energie, ModeEnergie
from equipement import EquipementToutOuRien, Equipement
from stockage import ChauffeEau

from stockage import Stockage

logger = logging.getLogger(__name__)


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
        self.stockage: Stockage = stockage

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info(f"Configuration de l'équipement Ariston")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","capacite","puissance","temperature_max","temperature_min","periode_suivi","marge_activation","periode_analyse","priorite"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str:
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
        return ""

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
                    action = Equipement.Action('temperature_consigne', self.temperature_min)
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
                    action = Equipement.Action('temperature_consigne', self.temperature_jour)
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
        logger.info("Lancement de la tache de l'equipement.py Ariston")
        self.charger_profil_temperature()
        # Initier le suivi du chauffe-eau
        datation:int = int(dt.now(timezone.utc).timestamp()) // self.periode_suivi * self.periode_suivi
        self.estimer_demande(datation)
        try:
            while not self.arret.is_set():
                try:
                    action: Equipement.Action = self.queue.get()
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
