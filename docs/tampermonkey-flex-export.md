# IBKR-Daten mit Tampermonkey exportieren

Das Userscript erstellt die Flex-Abfrage im IBKR-Kundenportal und lädt die XML-Dateien für die ausgewählten Jahre herunter.

## Was das Skript automatisiert

- **Optimierte Flex-Abfrage.** Das Skript wählt sieben für den Rechner relevante Berichtssektionen aus. Dazu gehören die Kontoinformationen mit Konto-ID und Basiswährung, Kapitalmaßnahmen, Finanzinstrumente, Forex-G&V-Details, die Performance-Zusammenfassung in Basiswährung, die Kapitalflussrechnung und Trades. Es aktiviert die benötigten Detailstufen wie Ausführungen und geschlossene Lots und ergänzt die Umrechnungskurse. Die überschaubare Auswahl macht die XML-Dateien schlanker und kann den Export beschleunigen.
- **Einmal einrichten.** Das Skript legt die Abfrage `KonvexInvestment ibkr-steuer - v1` an, wenn sie fehlt. Danach verwendet es die gespeicherte Abfrage wieder.
- **Zeitraum auswählen.** Du kannst alle verfügbaren Jahre, das laufende Jahr oder einzelne Jahre exportieren. Das Skript ermittelt die verfügbaren Jahre anhand des IBKR-Kalenders.
- **Download und Dateinamen.** Das Skript startet jeden Download automatisch und schlägt pro Jahr einen eigenen Dateinamen vor, etwa `KonvexInvestment_ibkr-steuer_-_v1-2025.xml`. Ein Export seit Jahresbeginn endet zusätzlich auf `-YTD`, etwa `KonvexInvestment_ibkr-steuer_-_v1-2026-YTD.xml`. Je nach Browsereinstellung bestätigst du den Speicherort für jede Datei.

## 1. Userscript installieren

1. Installiere die Erweiterung im Browser. [Tampermonkey](https://www.tampermonkey.net/)
2. Erlaube in einem Chromium-Browser wie Chrome, Edge oder Brave die Ausführung von Userscripts in den Erweiterungsdetails. Die Option kann **Allow User Scripts** heißen. [Tampermonkey-Hilfe](https://www.tampermonkey.net/faq.php?locale=en#Q209)
3. Öffne die Skriptdatei auf GitHub, klicke **Raw** und bestätige in Tampermonkey mit **Installieren**. [Skriptdatei](../scripts/ibkr-flex-export.user.js)

## 2. Flex-Abfragen in IBKR öffnen

Melde dich im IBKR-Kundenportal an und öffne **Performance & Berichte → Flex-Abfragen**. Wähle das gewünschte Konto aus, wenn dein Zugang mehrere Konten umfasst. [Flex-Abfragen bei IBKR Irland](https://www.interactivebrokers.ie/AccountManagement/AmAuthentication?action=FlexQueries)

Das Skript unterstützt die deutsche und englische Oberfläche des IBKR-Kundenportals. Das Tampermonkey-Kommando und die Jahresauswahl sind auf Englisch beschriftet.

## 3. Export starten

Öffne das Tampermonkey-Menü in der Browserleiste und wähle **Export ibkr-steuer XML…**. Beim ersten Start legt das Skript die Abfrage an. Sobald die Abfrage gespeichert ist, erscheint die Jahresauswahl.

![Tampermonkey-Menü mit dem Kommando „Export ibkr-steuer XML…“](images/tampermonkey-export-menu.png)

## 4. Jahre auswählen und XML-Dateien speichern

- **All years** exportiert alle verfügbaren Jahre und ist vorausgewählt.
- **Current year to date** exportiert das laufende Jahr seit Jahresbeginn.
- **Custom years** zeigt die verfügbaren Jahre. Wähle anschließend die gewünschten Jahre per Kontrollkästchen aus.

![Jahresauswahl mit der Voreinstellung „All years“ und der Schaltfläche „Export“](images/tampermonkey-jahresauswahl.png)

Klicke **Export** und bestätige gegebenenfalls die Speicherdialoge im Browser.

## 5. XML-Dateien hochladen

Lade die Datei des gewünschten Steuerjahrs und bei Bedarf die separaten Vorjahresdateien gemeinsam in den Rechner. Er berechnet das neueste Jahr im Upload und nutzt frühere Dateien als Historie, etwa für Optionsgeschäfte über den Jahreswechsel. [IBKR-Steuerrechner öffnen](https://konvexinvestment.github.io/ibkr-steuer/)
