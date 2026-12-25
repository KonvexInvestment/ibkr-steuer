# IBKR Steuerbericht: Anlage KAP

Automatische Berechnung von Anlage KAP, KAP-INV und SO aus Interactive Brokers Flex Query XML-Exporten. Die Berechnung läuft komplett im Browser: keine Installation, kein Anwendungsserver, die hochgeladenen Kontodaten bleiben auf dem eigenen Rechner.

**[Jetzt starten](https://konvexinvestment.github.io/ibkr-steuer/)**

## Features

- **Steuervorschau im laufenden Jahr** mit geschätzter Reststeuer und Vergleich für offene Optionen und gängige Strategien wie Spreads, Butterflies, Iron Condors, Strangles und Box Spreads
- **Zwei-Töpfe-Berechnung** (Aktien vs. Sonstiges) gemäß §20 Abs. 6 EStG mit Aufschlüsselung nach Gattungen
- **EUR- und USD-Basiswährung**: USD-Konten werden mit Tageskursen (IBKR-Kurse aus dem Export, ergänzt um EZB-Referenzkurse) in EUR umgerechnet. Das Währungsergebnis auf das USD-Guthaben rechnet er selbst aus den Kontobewegungen (Statement of Funds) in Euro
- **InvStG ETF-Klassifizierung**: Teilfreistellung (30 %, 15 %, 60 %, 80 %, 0 %) und Anlage KAP-INV mit den ELSTER-Rohwerten vor Teilfreistellung; ein durchsuchbarer Transparenzkatalog zeigt Zuordnung, Begründung, Nachweisstatus und Quellen und lässt sich als CSV exportieren
- **Anlage SO**: physische Gold-ETCs mit Lieferanspruch als privates Veräußerungsgeschäft nach §23 EStG, inklusive Prüfung der einjährigen Spekulationsfrist (BFH VIII R 35/14 zur Veräußerung, VIII R 4/15 zur physischen Auslieferung)
- **Stillhalterprämien**: Erkennung und Trennung bei Call- und Put-Assignments (BMF Rn. 25-35), auch über den Jahreswechsel, nach Optionssplits und bei abweichenden IBKR-Symbolschreibweisen
- **Tageskurs-Methode**: Fremdwährungskorrektur je Lot nach §20 Abs. 4 S. 1 EStG (optional)
- **FX-Währungsgewinne und -verluste** nach §20 Abs. 2 S. 1 Nr. 7 EStG: bei EUR-Konten primär aus IBKRs Ergebnis je Buchung, ersatzweise über eine eigene FIFO-Näherung. Bei USD-Konten (und manchen EUR-Konten nach einem Wechsel der Kontowährung) misst IBKR in Dollar; dort rechnet das Tool eine eigene FIFO in Euro über alle Kontobewegungen. Fehlen diese im Export, bleibt der Teil offen und wird als Prüffall ausgewiesen. Tilgungen von Fremdwährungsschulden bleiben außen vor. Das ist eine bewusst konservative Auslegung: BMF Rn. 131 knüpft die Erfassung an ein Fremdwährungsguthaben, äußert sich zur Schuldseite aber nicht ausdrücklich
- **Quellensteuer**: ausländische Quellensteuer in Zeile 41, deutsche Kapitalertragsteuer getrennt davon in Zeile 7/37/38. Die anrechenbare Fonds-Quellensteuer setzt der Standardmodus als Rohsteuer abzüglich Teilfreistellung an; eine ereignisbezogene Prüfung je Ausschüttung mit DBA-Höchstsätzen (BMF Rn. 148) lässt sich als Beta zuschalten
- **Multi-Account und Multi-XML**: mehrere Konten in einem Upload, Quartalsexporte eines Jahres werden zusammengeführt, Vorjahres-XMLs vervollständigen Stillhalter-Matching und FX-Historie. Alle Konten müssen dieselbe Basiswährung haben
- **Prüffälle statt stiller Annahmen**: unbekannte Instrumentenkategorien, unbekannte Buchungscodes und wirklich unbekannte Produkte werden ausgewiesen statt geraten. Die katalogisierten US-Limited-Partnerships USO und UNG (§1 Abs. 3 Nr. 2 InvStG) werden pragmatisch in Topf 2 (§20 EStG) mitgerechnet und zusätzlich mit separater Einzelaufschlüsselung (inkl. Verlustanteil Z. 22, beobachteter QSt ohne automatische Anrechnung in Z. 41) und K-1/K-3-Prüfhinweis ausgewiesen; nicht katalogisierte `STK`/`LTD PART`-Titel werden derzeit nicht automatisch als Personengesellschaft erkannt
- **Plausibilitätscheck** gegen IBKRs eigene Summen, optional zusätzlich gegen den IBKR-Standardbericht als CSV. Dieser Abgleich ist nur bei einem einzelnen Konto verfügbar
- Optionen, Futures, T-Bills, Anleihen, Optionsscheine, CFDs, Dividenden, Zinsen, Stückzinsen, PIL
- Export als Textreport und als Excel-Steuerreport mit allen Detailpositionen
- Berechnungsschritte und steuerliche Regeln direkt in der App dokumentiert

## So funktioniert es

[![Video-Anleitung: XML-Datei in IBKR erstellen (3:44)](assets/xml-video-readme.jpg)](https://konvexinvestment.de/ibkr-steuerrechner/#xml-export)

Video-Anleitung (3:44) zu den Schritten 1 bis 3 im IBKR-Kundenportal: [XML-Datei in IBKR erstellen](https://konvexinvestment.de/ibkr-steuerrechner/#xml-export)

1. In IBKR einloggen: Performance & Berichte → Flex-Abfragen
2. Neue Flex Query anlegen: alle Sektionen aktivieren und in jeder Sektion alle Felder auswählen, Format XML, Zeitraum auf das gewünschte Steuerjahr. Fehlen bei den Trades die Felder Symbol, Conid, Transaction ID, Trade Price oder (bei Optionen) Underlying Symbol, Underlying Conid und Open/Close Indicator, bricht das Tool mit einer Fehlermeldung ab, weil sich Prämien sonst nicht berechnen und Andienungen nicht der Aktie zuordnen lassen. Fehlt die Sektion Statement of Funds, fehlen Dividenden, Zinsen und Quellensteuer im Ergebnis; das Tool meldet das als Prüffall. Im Abschnitt Trades unter Levels of Detail sowohl Executions als auch Closed Lots auswählen: Ohne Closed Lots entfallen Tageskurs-Korrektur, Kaufsteuer-Zuordnung (TTAX) und die Haltefrist-Prüfung für Anlage SO, und Prämien aus Andienungen können zusätzlich zur Stillhalterprämie im Veräußerungsergebnis stecken bleiben. Bei Open Positions Summary und Lot auswählen. Unter General Configuration **Include Currency Rates?** auf Yes stellen (das ist keine eigene Sektion): Die Tageskurs-Methode nutzt diese Tageskurse, bei USD-Basiskonten sind sie ab dem Steuerjahr 2026 für die Umrechnung in Euro nötig
3. XML-Datei herunterladen
4. Auf der [Webseite](https://konvexinvestment.github.io/ibkr-steuer/) hochladen, fertig

Das Steuerjahr wird aus dem Berichtszeitraum der XML automatisch erkannt. Für genauere Ergebnisse können zusätzlich Vorjahres-XMLs hochgeladen werden: sie liefern das Stillhalter-Matching über den Jahreswechsel und eine vollständigere Lot-Historie für die FX-Berechnung. Fehlen sie, ordnet der Rechner die Prämie eines Vorjahres-Shorts, der im Steuerjahr zurückgekauft wurde, verfallen ist oder angedient wurde, über die Closed Lots dem Verkaufsjahr zu und meldet das als Prüffall. Aktien und Fondsanteile aus Andienungen früherer Jahre brauchen weiterhin die Vorjahres-XMLs, sonst steckt die Optionsprämie noch im Ergebnis; einen Verdacht meldet der Rechner als Prüffall. Fehlt der Kurs des Kauftags, nimmt er für USD den EZB-Referenzkurs (enthalten für 2024 und 2025), sonst einen Ersatzkurs mit Prüffall.

Die technischen XML-Felder sind grundsätzlich unabhängig von der Portalsprache. Am besten getestet ist derzeit eine englische Flex Query; einzelne von IBKR gelieferte Beschreibungstexte können sprachabhängig sein.

### Anschaffungskosten bei Depotüberträgen ergänzen

Aktiviere für Depotüberträge in der Flex-Abfrage die Sektion **Transfers** mit den Detailstufen **Transfer** und **Lot**. Lade auch den Bericht aus dem Jahr des Übertrags hoch, wenn er vor dem Steuerjahr lag.

Unter **Prüffälle → Anschaffungskosten** kannst du pro Übertrag oder eindeutig zugeordnetem Verkauf mehrere ursprüngliche Kauftranchen mit Datum, Stückzahl und Stückpreis oder Gesamtkosten erfassen. Dort lassen sich auch IBKR-Anschaffungsdaten als CSV importieren und zur späteren Wiederverwendung exportieren. Die CSV verwendet `Data Discriminator`, `Entry ID`, `Symbol`, `Currency`, `Quantity`, `Acquisition Date`, `TotalCost` und `Editable`. Auf jede `Summary`-Zeile folgen ihre `Lot`-Zeilen. `TotalCost` sind die Gesamtkosten der jeweiligen Kauftranche in der angegebenen Währung.

Fehlt die Kostenbasis einer geschlossenen Tranche, zeigt der Rechner einen kritischen Prüffall an. Er verwendet ergänzte Kosten für eindeutig belegte Verkäufe und lässt den Hinweis offen, wenn die Zuordnung unklar ist oder der benötigte Anschaffungskurs fehlt. Die vorläufigen Berichte enthalten den Hinweis ebenfalls.

## Steuervorschau und Jahreswechsel

1. Pro Konto eine Flex Query vom Jahresanfang bis zum gewünschten Stichtag exportieren. Getrennte, überschneidungsfreie Zeiträume funktionieren ebenfalls. Jedes Kalenderjahr benötigt eine eigene XML, weil die FIFO-Summen sonst nicht trennbar sind. Für Optionen **Trades → Executions** mit Ausführungspreis und Wechselkurs, **Open Positions → Summary und Lot** mit allen Feldern und die XMLs der Eröffnungsjahre laden. Für USD-Basiskonten unter General Configuration **Include Currency Rates?** auf Yes stellen und **Statement of Funds** mit allen Optionen und Feldern aktivieren; für die Anschaffungskurse des USD-Guthabens auch die Exporte der Vorjahre laden. Vor Übernahme aggregierter Devisenergebnisse aus einer optionalen CSV müssen Kontonummer und Zeitraum mit den XMLs übereinstimmen.
2. Die Übersicht zeigt für ein Teiljahr automatisch die geschätzte Reststeuer der geladenen Buchungen. Unter **Steuervorschau** lassen sich der noch freie Sparer-Pauschbetrag und vorhandene Verlustvorträge für alle geladenen Konten zusammen eintragen. Alle drei Eingaben starten bei null. Offene kritische Prüffälle stehen als Warnung direkt über der Schätzung.
3. Direkt unter der Schätzung stehen die offenen Positionen, die über den Jahreswechsel laufen und deren Glattstellung die Steuer des laufenden Jahres senkt: je Position die Zahlung beim Schließen und die Minderung, darüber die Summe für alle zusammen. Als Frist nennt der Rechner den vorletzten Wochentag des Jahres, damit auch die Abrechnung noch ins Steuerjahr fällt. Das Schließen verschiebt die Steuer vor allem in ein anderes Jahr; verfällt eine Option wertlos, entsteht gar kein Aufwand. Unter **Steuervorschau** lassen sich die Positionen per Häkchen gemeinsam durchrechnen, da sich die einzelnen Steuereffekte nicht einfach addieren lassen. Unter **Gruppen und Legs** stehen alle offenen Optionsgruppen, auch solche, die noch im Steuerjahr auslaufen. Außerhalb erkannter Boxen sind auch einzelne Legs auswählbar. Jede Auswahl umfasst die volle Stückzahl des jeweiligen Kontrakts. Die Gruppierung beruht auf dem Bestand und kann unabhängige Geschäfte zusammenfassen. Vor einer Entscheidung alle Legs und das verbleibende Risiko prüfen.

**Beispiel mit synthetischen Daten.** Eine Box weist nur 45,50 € unrealisierten Verlust aus. Aus ihren offenen Short-Optionen sind im laufenden Jahr schon 9.282 € Prämien erfasst. Der Rückkauf mindert Topf 2 um den vollen Rückkaufpreis. Bei den Long-Optionen zählt das Verkaufsergebnis. Zusammen sinkt Topf 2 im Beispiel um 9.327,50 €. Die geschätzte Reststeuer sinkt von 2.791,00 € auf 330,87 €. Die Belastung kann sich ins Folgejahr verschieben. [BMF zur Behandlung von Optionen, Rn. 20 bis 35](https://stberh.bundesfinanzministerium.de/esth/2025/B-Anhaenge/Anhang-19/II/anhang-19-II.html)

![Steuervorschau mit einer synthetischen Box und einem Butterfly](assets/steuervorschau.png)

**Annahmen und Grenzen**

- Die Schätzung umfasst KAP und den steuerpflichtigen Teil der Fondserträge. Aktienverluste mindern nur Aktiengewinne. Auf verbleibende Erträge nach Verlustverrechnung und Pauschbetrag setzt die Vorschau 25 % an. Die angerechnete ausländische Quellensteuer mindert diese Steuer höchstens bis auf null. Danach berücksichtigt der Rechner 5,5 % Soli und bereits einbehaltene deutsche Steuern. Kirchensteuer, Günstigerprüfung, Anlage SO und weitere Depots bleiben außen vor. [§ 20 EStG](https://www.gesetze-im-internet.de/estg/__20.html) · [§ 32d EStG](https://www.gesetze-im-internet.de/estg/__32d.html) · [§ 4 SolzG](https://www.gesetze-im-internet.de/solzg_1995/__4.html)
- Für die Vorschau wird die Quellensteuer je Konto und Ausschüttung auf 25 % des jeweiligen steuerpflichtigen Ertrags und ggf. auf den hinterlegten DBA-Satz begrenzt. Ohne eindeutige Zuordnung gibt es keine geschätzte Gutschrift. Weitere Ermäßigungsansprüche bleiben zu prüfen. Der Formularwert in Zeile 41 bleibt von der Vorschau unabhängig.
- Für die Schließung gelten IBKR-Marktwert und Stichtagskurs. Bei Long-Optionen rechnet der Rechner die verbleibenden FIFO-Käufe zu ihren historischen Kursen um und gleicht Stückzahl und Kostenbasis mit dem Bestand ab. Bei fehlendem Kaufnachweis bleibt die Gruppe aus dem Vergleich. Fehlt zu einem offenen Short der Eröffnungsverkauf, warnt der Rechner, weil die Prämie in der Schätzung fehlen kann. Als Vorjahresposition gilt ein solcher Short nur, wenn alle Lots in Open Positions vor dem Steuerjahr eröffnet wurden oder, ohne Lots, der Export am 1. Januar beginnt und keinen Verkauf derselben Option enthält. Er wird dann mit dem Rückkaufpreis verglichen, weil seine Prämie ins Eröffnungsjahr gehört. Bei der Umrechnung von USD-Buchungen in EUR akzeptiert der Rechner bei fehlendem Tageskurs höchstens sieben Tage alte Kurse. Ausführungskurse, Gebühren, Geld-Brief-Spannen und gesonderte FX-Ergebnisse können abweichen. Ist das FX-Ergebnis eines Kontos nicht ermittelt (etwa bei Basiswährung USD ohne Statement of Funds), fehlt es in der Schätzung; der Rechner zeigt das als Vorbehalt neben der Reststeuer.
- Für erkannte Index-Boxen auf SPX, DAX, ESTX50 und SMI mit Verfall im Steuerjahr berücksichtigt der Vergleich separat einen Barausgleich in diesem Jahr zur Strike-Differenz bei unverändertem Wechselkurs. Den tatsächlichen Buchungstag insbesondere Ende Dezember prüfen. Sonstige Verfälle, Ausübungen, Andienungen und künftige Buchungen werden nicht vorhergesagt.
- Der Rechner nennt Lücken je Konto. Wochenenden und Neujahr zählen bei der Abdeckungsprüfung als handelsfrei, andere Feiertage können Hinweise auslösen. TXT und XLSX kennzeichnen Teiljahre und enthalten ausschließlich den gebuchten Zwischenstand. Für die Abgabe den vollständigen Jahresbericht laden.

## Datenschutz

Die Berechnung läuft **vollständig im Browser** via WebAssembly (stlite/Pyodide). Es gibt keinen Anwendungsserver und keine Datenbank: Die hochgeladenen IBKR-Dateien werden weder übertragen noch gespeichert und verlassen den Rechner nicht.

Beim Laden der Seite holt der Browser allerdings die Seite selbst von GitHub Pages, die Laufzeitumgebung (stlite/Pyodide) von jsDelivr und einige Python-Pakete, darunter openpyxl für den Excel-Export, von PyPI (pypi.org und files.pythonhosted.org). Diese Dienste sehen dabei die IP-Adresse, bekommen aber keine Kontodaten zu sehen. Wer auch das vermeiden möchte, klont das Repository und startet die App lokal (siehe unten).

## Lokale Entwicklung

### macOS / Linux

```bash
git clone https://github.com/KonvexInvestment/ibkr-steuer.git
cd ibkr-steuer
python3 -m venv .venv
source .venv/bin/activate
python -m pip install streamlit openpyxl
python -m streamlit run app.py
```

### Windows 10/11 (PowerShell)

```powershell
git clone https://github.com/KonvexInvestment/ibkr-steuer.git
cd ibkr-steuer
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install streamlit openpyxl
python -m streamlit run app.py
```

Falls PowerShell die Aktivierung blockiert, kann die App auch ohne Aktivierung gestartet werden:

```powershell
.\.venv\Scripts\python.exe -m pip install streamlit openpyxl
.\.venv\Scripts\python.exe -m streamlit run app.py
```

### Tests

Die synthetischen Regressionstests in `tests/` laufen ohne weitere Daten und decken die bekannten Fehlerklassen ab (Cross-Year-Stillhalter, FX-FIFO, KAP-INV, Kategorie-Routing und weitere). Alle zusammen oder einzeln:

```bash
python run_tests.py
python run_tests.py test_cross_year_series test_asset_category_routing
```

`python run_tests.py` führt alle Dateien `tests/test_*.py` aus. Liegt lokal ein `test_data/`-Verzeichnis mit echten Kontodaten, laufen vorher zusätzlich Audit-Szenarien gegen echte IBKR-Exporte. Das Verzeichnis gehört nicht ins Repository; ohne es meldet der Runner, dass die Audit-Szenarien fehlen, und führt nur die synthetischen Tests aus. Dieselben Tests laufen bei jedem Pull Request in GitHub Actions.

## Steuerliche Grundlagen

- [Abschlussvermerk zur InvStG-Produktklassifikation](docs/product_classification_research.md): Rechtskette, Produktentscheidungen, Primärquellen und Grenze der Bindungswirkung
- §1 Abs. 2, 3 InvStG i.V.m. §1 Abs. 1 KAGB: Fondsbegriff und Ausschluss von Personengesellschaften
- §20 EStG: Einkünfte aus Kapitalvermögen
- §20 InvStG: Teilfreistellung für Investmentfonds (Abs. 1 Aktienfonds, Abs. 2 Mischfonds, Abs. 3 Immobilien- und Auslands-Immobilienfonds)
- §23 Abs. 1 Nr. 2 EStG: private Veräußerungsgeschäfte (Anlage SO)
- BMF-Schreiben vom 14.05.2025: Einzelfragen zur Abgeltungsteuer (Rn. 25-35 Stillhalter, Rn. 118-123 Verlustverrechnung, Rn. 131 Fremdwährungsguthaben, Rn. 148 anrechenbare ausländische Steuer)
- Jahressteuergesetz 2024: Abschaffung des 20.000 Euro Caps für Verluste aus Termingeschäften
- Zeilennummern beziehen sich auf Anlage KAP und KAP-INV 2025

## Haftungsausschluss

Dieses Tool dient ausschließlich zur Unterstützung bei der Steuererklärung. Es ersetzt keine steuerliche Beratung. Die Ergebnisse sind vor der Abgabe zu prüfen, bei Unsicherheiten ist eine Steuerberatung hinzuzuziehen. Keine Gewähr für Richtigkeit oder Vollständigkeit.

## Lizenz

MIT License
