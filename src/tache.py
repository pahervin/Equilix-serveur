from queue import Queue
from threading import Thread, Event
from typing import List


class TacheArretable(Thread):
    def __init__(self):
        super().__init__()
        self.clients:List[TacheFile] = []
        self.arret = Event()

    def arreter(self) -> None:
        self.arret.set()

    def abonner(self, clients:List[TacheFile]) -> None:
        self.clients = clients


class TacheFile(TacheArretable):
    def __init__(self, taille_file:int=1):
        super().__init__()
        self.queue = Queue(taille_file)

    def arreter(self) -> None:
        super().arreter()
        self.queue.shutdown()


class SuiviPeriodique(TacheArretable):
    def __init__(self, periode:int=1):
        super().__init__()
        self.periode = periode
        self.arret = Event()

    def definir_periode(self, periode:int) -> None:
        self.periode = periode
