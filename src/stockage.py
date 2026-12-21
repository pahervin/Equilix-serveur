import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime as dt, timezone
from threading import Semaphore
from typing import Dict, List

from constantes import SecondesParHeure, SecondesParJour
from meteo import Prevision
from suivis import Puissances, Cumuls
from tache import TacheFile

logger = logging.getLogger(__name__)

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


@dataclass
class ChauffeEau:
    datation:int = 0
    temperature_consigne:float = 0.0
    temperature_eau:float = 0.0
    en_chauffe:bool = False
