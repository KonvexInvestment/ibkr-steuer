# IBKR-Daten mit Tampermonkey exportieren

Das Userscript erstellt die Flex-Abfrage im IBKR-Kundenportal und lädt die XML-Dateien für die ausgewählten Jahre herunter.

## Was das Skript automatisiert

- **Optimierte Flex-Abfrage.** Das Skript wählt die für den Rechner relevanten Berichtssektionen und Detailstufen aus. Dazu gehören Ausführungen, geschlossene Lots, Umrechnungskurse und Depotüberträge samt den von IBKR geführten Anschaffungslosen. In der Sektion `Transfers` wählt das Skript die Felder zur Zuordnung und Kostenbasis aus. Die überschaubare Auswahl macht die XML-Dateien schlanker und kann den Export beschleunigen.
- **Einmal einrichten.** Das Skript legt die Abfrage `KonvexInvestment ibkr-steuer - v2` an, wenn sie fehlt. Danach verwendet es die gespeicherte Abfrage wieder.
- **Zeitraum auswählen.** Du kannst alle verfügbaren Jahre, das laufende Jahr oder einzelne Jahre exportieren. Das Skript ermittelt die verfügbaren Jahre anhand des IBKR-Kalenders.
- **Download und Dateinamen.** Das Skript startet jeden Download automatisch und schlägt pro Jahr einen eigenen Dateinamen vor, etwa `KonvexInvestment_ibkr-steuer_-_v2-2025.xml`. Ein Export seit Jahresbeginn endet zusätzlich auf `-YTD`, etwa `KonvexInvestment_ibkr-steuer_-_v2-2026-YTD.xml`. Je nach Browsereinstellung bestätigst du den Speicherort für jede Datei.

## 1. Userscript installieren

1. Installiere die Erweiterung im Browser. [Tampermonkey](https://www.tampermonkey.net/)
2. Erlaube in einem Chromium-Browser wie Chrome, Edge oder Brave die Ausführung von Userscripts in den Erweiterungsdetails. Die Option kann **Allow User Scripts** heißen. [Tampermonkey-Hilfe](https://www.tampermonkey.net/faq.php?locale=en#Q209)
3. Öffne die Skriptdatei auf GitHub, klicke **Raw** und bestätige in Tampermonkey mit **Installieren**. [Skriptdatei](../scripts/ibkr-flex-export.user.js)

## 2. Im IBKR-Kundenportal anmelden

Melde dich im IBKR-Kundenportal an. Du kannst den Export von jeder Seite des Portals aus starten oder vorher selbst **Performance & Berichte → Flex-Abfragen** öffnen. Wähle das gewünschte Konto aus, wenn dein Zugang mehrere Konten umfasst. [Flex-Abfragen bei IBKR Irland](https://www.interactivebrokers.ie/AccountManagement/AmAuthentication?action=FlexQueries)

Das Skript unterstützt die deutsche und englische Oberfläche des IBKR-Kundenportals. Das Tampermonkey-Kommando und die Jahresauswahl sind auf Englisch beschriftet.

## 3. Export starten

Öffne das Tampermonkey-Menü in der Browserleiste und wähle **Export ibkr-steuer XML…**. Auf der Seite mit den Flex-Abfragen läuft der Export im aktuellen Tab. Von einer anderen Seite aus öffnet das Skript die Flex-Abfragen in einem neuen Tab und startet dort automatisch. Der bisherige Tab bleibt unverändert. Falls IBKR im neuen Tab eine Anmeldung verlangt, geht es danach dort weiter.

Beim ersten Start legt das Skript die Abfrage an. Sobald die Abfrage gespeichert ist, erscheint die Jahresauswahl.

![Tampermonkey-Menü mit dem Kommando „Export ibkr-steuer XML…“](images/tampermonkey-export-menu.png)

## 4. Jahre auswählen und XML-Dateien speichern

- **All years** exportiert alle verfügbaren Jahre und ist vorausgewählt.
- **Current year to date** exportiert das laufende Jahr seit Jahresbeginn.
- **Custom years** zeigt die verfügbaren Jahre. Wähle anschließend die gewünschten Jahre per Kontrollkästchen aus.

![Jahresauswahl mit der Voreinstellung „All years“ und der Schaltfläche „Export“](images/tampermonkey-jahresauswahl.png)

Klicke **Export** und bestätige gegebenenfalls die Speicherdialoge im Browser.

## 5. XML-Dateien hochladen

Lade die Datei des gewünschten Steuerjahrs und bei Bedarf die separaten Vorjahresdateien gemeinsam in den Rechner. Er berechnet das neueste Jahr im Upload und nutzt frühere Dateien als Historie, etwa für Optionsgeschäfte über den Jahreswechsel. [IBKR-Steuerrechner öffnen](https://konvexinvestment.github.io/ibkr-steuer/)
