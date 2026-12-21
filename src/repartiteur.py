import ast
import copy
import logging
import time
from datetime import datetime as dt, timezone, timedelta
from operator import attrgetter
from threading import Semaphore
from typing import List, Dict

from dateutil import tz

from constantes import SecondesParJour, SecondesParHeure, SecondesParMinute, QuartHeureParHeure, HeuresParJour, \
    SecondesParQuartHeure
from energie import PeriodeEnergie, ModeEnergie, Energie
from equipement import EquipementsNonPilotes
from equipt_ariston import EquipementAriston
from equipt_wattpilot import EquipementWattpilotFlex
from meteo import Prevision, DureePrevisionPassee
from stockage import Stockage
from suivis import Puissances
from tache import TacheFile

logger = logging.getLogger(__name__)

class Repartiteur(TacheFile):
    def __init__(self, stockage: Stockage):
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
        self.periodes_energie:List[PeriodeEnergie] = [
            PeriodeEnergie(0, SecondesParJour, ModeEnergie.HeureCreuseEtSolaire)]
        self.mode_courant: ModeEnergie = ModeEnergie.Indefini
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

    def changer_valeur(self, element, valeur_str) -> str:
        message:str = ""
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

    def changer_valeur_compteur(self, element, valeur_str) -> str:
        message:str = ""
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

    def changer_valeur_onduleur(self, element, valeur_str) -> str:
        message:str = ""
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

    def changer_heures_creuses(self, valeur_str:str) -> str:
        message:str = ""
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

    def changer_valeur_equipement(self, nom_equipement, element:str, valeur_str:str) -> str:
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

    def ajouter_equipements(self, configuration: Dict[str, Dict[str, str]], acces: Dict[str, Dict[str, str]], clients: List[
        TacheFile]) -> None:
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

    def evaluer_disponibilite(self, puissance: Puissances) -> float:
        # La puissance disponible est négative en cas de surconsommation par rapport à la planification
        puissance_disponible:float = 0.0
        if puissance.compteur > self.puissance_abonnement:
            puissance_disponible = self.puissance_abonnement - puissance.compteur
        else:
            mode_energie: ModeEnergie = ModeEnergie.Minimal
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

    def repartir(self, puissance: Puissances) -> None:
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
        precedant: Energie | None = None
        periode_energie: PeriodeEnergie = None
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
        return {energie.heure: round(energie.planifiee * QuartHeureParHeure) for energie in self.energies}

    def lire_energies_planifiees(self) -> Dict[int, float]:
        return {energie.heure: round(energie.planifiee) for energie in self.energies}

    def lire_etat(self):
        etat = {}
        for equipement in self.equipements:
            etat[equipement.nom] = equipement.lire_etat()
        return etat
