# DLMDWWDE02_Data_Project

Umestzung einer Echtzeitanwendung zur Erfassung von
Temperaturdaten.

## Getting Started

### Abhängikeiten

* Docker

### Installieren

* Repository herunterladen
* Entzippen
* Im src ordner docker compose ausführen
```
docker compose up
```
* Um den beigelegten tester zu nutzen muss dieser mit der IP des Hostes intialisiert werden
* dazu im ordner tester das testerimage erstellt werden
```
docker build -t tester .
```
* und das image danach mit der richtigen IP laufen lassen
```
docker run -d --name instanz1 -e SERVER_IP=<insert host ip> tester
```

### Programm ausführen

* Im src ordner docker compose ausführen
```
docker compose up
```
* Grafana im Webbrowser öffnen
```
http://localhost:3000/d/ad2c869/tempcurve?orgId=1&from=now-5s&to=now&timezone=browser&refresh=5s
```
* Zum herunterfahren:
```
docker compose down
```

## Author

Pascal Köbele
pascal.koebele@gmail.com

## Acknowledgments

Inspiration, code snippets, etc.
* [readme-template](https://gist.github.com/DomPizzie/7a5ff55ffa9081f2de27c315f5018afc#file-readme-template-md)
