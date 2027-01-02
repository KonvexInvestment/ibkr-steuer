# Produktklassifikation InvStG – Abschlussvermerk 2026

Stand: 8. August 2026

## Ergebnis

Die bisherige Quarantäne für Single-Asset-/Grantor-Trusts, Commodity Pools,
US-Spot-Krypto-Trusts, Closed-End Funds, JEPI/JEPQ sowie USO/UNG ist fachlich
aufgelöst. Für keines dieser bekannten Produkte wird ein alter Rechenpfad mehr
als provisorischer Fallback benutzt.

Die Entscheidungen sind:

- Passive Trust-/Commodity-Strukturen wie GLD, IAU, SLV, GLDM, PALL, IBIT,
  GBTC, ETHE, BSOL, DBC, DBB, GSG, WEAT, BDRY, FXE, CPER, SVIX sowie die
  ProShares-Trust-II-Produkte BOIL, UVXY, UGL und AGQ sind Investmentfonds nach
  § 1 Abs. 2 InvStG i.V.m. § 1 Abs. 1 KAGB. Mangels verbindlicher
  Kapitalbeteiligungsquote sind sie `sonstiger_fonds` mit 0 %
  Teilfreistellung.
- BITX (Volatility Shares Trust, ergänzt am 22. Dezember 2026) ist nach dem
  Investment Company Act von 1940 registriert und legt mindestens 80 % in
  Bitcoin-bezogenen Instrumenten an, vor allem Futures
  ([Prospekt vom 26.06.2026](https://www.sec.gov/Archives/edgar/data/1884021/000121390026072183/ea0295205-01_485bpos.htm)).
  Ohne Kapitalbeteiligungsquote ist der Fonds `sonstiger_fonds`. SVIX gehört
  zum VS Trust, einem anderen Emittenten.
- BITO trägt seit dem Reverse-Split 1:2 am 19. November 2026 die ISIN
  US74350X4051 statt US74347G4405
  ([ProShares-Mitteilung](https://www.proshares.com/press-releases/proshares-announces-share-splits)).
  Fonds und Einordnung bleiben gleich; der Katalog führt beide Kennnummern.
- TSLL und YMAX (ergänzt am 22. Dezember 2026) sind `sonstiger_fonds`. Bei TSLL
  gilt die 80-%-Anlagequote für TSLA-Aktien und Derivate zusammen
  ([Kurzprospekt vom 02.04.2024](https://www.sec.gov/Archives/edgar/data/1424958/000119312524083681/d823444d497k.htm)).
  YMAX ist ein Dachfonds, dessen Zielfonds überwiegend Optionen und
  US-Staatsanleihen einsetzen; einzelne halten Aktien direkt. Die 80-%-Quote
  des Prospekts gilt für diese Zielfonds, eine Mindestquote für
  Kapitalbeteiligungen (§ 2 Abs. 8 InvStG) enthält er nicht
  ([Prospekt vom 27.02.2026, ergänzt am 18.06.2026](https://www.sec.gov/Archives/edgar/data/0001924868/000199937126013072/yieldmax-497_061826.htm)).
- Die Defiance-Daily-Target-2X-ETFs (Tidal Trust II, ergänzt am
  25. Dezember 2026) sind `sonstiger_fonds`. Sie bilden die doppelte
  Tagesrendite eines Basiswerts laut Prospekten mit Swaps und gelisteten
  Optionen ab, besichert mit Staatsanleihen, Geldmarktfonds und ähnlichen
  Anlagen. Eine Mindestquote für Kapitalbeteiligungen (§ 2 Abs. 8 InvStG)
  enthalten sie nicht
  ([Prospekt vom 24.08.2026](https://www.sec.gov/Archives/edgar/data/0001924868/000199937126018549/defiance-485bpos_082426.htm)).
  Das gilt auch für die inzwischen geschlossenen Fonds; geprüft sind die
  Kurzprospekte aller 61 Fonds. Die veröffentlichten Bestände der laufenden
  Fonds enthielten Anfang Januar 2027 keine Aktien. BTFL heißt seit dem
  27. April 2026 KEEX. Reverse Splits ändern die ISIN; frühere ISINs stammen
  aus den
  [Mitteilungen](https://www.globenewswire.com/en/search/organization/Defiance%20ETFs)
  und Prospektnachträgen seit Ende 2024.
- XS2L (Xtrackers S&P 500 2x Leveraged Daily Swap, korrigiert am 2. Januar
  2027) ist `aktienfonds`, vorher stand der Fonds mit 0 % im Katalog. Die
  Swaps für den Hebel zählen nicht als Kapitalbeteiligung. Der Prospekt sieht
  daneben aber mindestens 51 % des Aktivvermögens in Aktien vor und nennt als
  Klassifizierung „Aktienfonds, Ziel-Mindestquote von 65 %“
  ([Juli 2024](https://tradersplace.de/fonds/dokumente/VPDE20240725-0002292054.pdf),
  [Mai 2025](https://www.investmentfonds.de/PDF/LU0274211480-prospekt.pdf),
  [Juli 2026](https://barmenia.documents.tools.factsheetslive.com/LU0274211480/vkp/de_DE/)).
  Für die Zeit vor Juli 2024 liegt kein Beleg vor, die Einstufung gilt dort
  unverändert.
- Registered Closed-End Funds sind ebenfalls Investmentfonds. BXMX, ETB und
  EXG sind wegen ihrer verbindlichen 80-%-Stammaktienpolitik `aktienfonds`.
  Die übrigen geprüften CEFs sind `sonstiger_fonds`, weil ihre maßgeblichen
  Dokumente keine verbindliche Quote von mehr als 50 % qualifizierenden
  Kapitalbeteiligungen festlegen.
- JEPI und JEPQ sind `aktienfonds`: Mindestens 80 % sind in Equity Securities
  anzulegen, während ELNs auf 20 % begrenzt sind. Damit verbleibt selbst am
  zulässigen ELN-Maximum eine Quote von mindestens 60 % direkter Equity
  Securities.
- USO und UNG sind Delaware Limited Partnerships. Sie sind nach § 1 Abs. 3
  Nr. 2 InvStG vom InvStG ausgeschlossen (kein KAP-INV-Fonds). Damit die
  Steuerberechnung Privatanleger nicht blockiert, werden die realisierten
  IBKR-Werte (PnL, Tageskurs, Ausschüttungen) pragmatisch in Anlage KAP
  (Topf 2, § 20 EStG) einbezogen und zusätzlich je ISIN mit Verlustanteil
  (Zeile 22) sowie einem deutlichen Prüfhinweis zu Schedule K-1/K-3 ausgewiesen;
  beobachtete US-Quellensteuer wird wegen § 32d Abs. 5 EStG / US-PTP-Einbehalt
  bewusst nicht automatisch in Zeile 41 angerechnet. Nicht katalogisierte
  börsennotierte Limited Partnerships (`STK` / `LTD PART`) sind von dieser
  Route derzeit nicht erfasst.
- ETNs und andere Schuldverschreibungen bleiben `no_invstg`. Deutsche
  physisch hinterlegte Gold-ETCs mit individuellem Lieferanspruch bleiben
  `anlage_so`.

Die exakten aktiven Kennnummern und die produktspezifischen Evidenzobjekte
stehen in `etf_classification.py`. Alle
aktiven ISIN-Schlüssel bestehen die ISO-6166-Prüfziffer.

Eine künftig erstmals auftauchende ISIN erhält keine automatische
`sonstiger_fonds`-Klassifikation. Sie bleibt technisch unklassifiziert und
erzeugt erst dann eine KAP-INV-Formularzeile, einen steuerpflichtigen
Kontrollwert oder anrechenbare Fonds-Quellensteuer, wenn der Nutzer eine
Fondsart auswählt und ausdrücklich bestätigt. Rohwerte bleiben zur Prüfung
sichtbar.

## 1. Gesetzliche Entscheidungskette

### 1.1 Fondsbegriff

[§ 1 Abs. 2 InvStG](https://www.gesetze-im-internet.de/invstg_2018/BJNR173010016.html)
knüpft für den Investmentfondsbegriff an Investmentvermögen nach § 1 Abs. 1
KAGB an. Die aufsichtsrechtliche Entscheidung der BaFin bindet die steuerliche
Einordnung nicht.

[§ 1 Abs. 1 KAGB](https://www.gesetze-im-internet.de/kagb/__1.html) verlangt
einen Organismus für gemeinsame Anlagen, der von mehreren Anlegern Kapital
einsammelt, es nach einer festgelegten Anlagestrategie zum Nutzen dieser
Anleger investiert und kein operativ tätiges Unternehmen außerhalb des
Finanzsektors ist.

Weder die aktuelle Fassung des InvStG noch § 1 Abs. 1 KAGB verlangen eine
Risikomischung oder mehrere Basiswerte. Ein passiver Single-Asset-Trust kann
daher Investmentvermögen sein. Entscheidend sind Kapitalpooling, festgelegte
Anlagestrategie, Anlegernutzen und fehlende operative Tätigkeit.

### 1.2 Gesetzliche Ausschlüsse

[§ 1 Abs. 3 InvStG](https://www.gesetze-im-internet.de/invstg_2018/BJNR173010016.html)
schließt bestimmte Rechtsträger aus. Relevant ist insbesondere Nr. 2 für
Personengesellschaften oder vergleichbare ausländische Rechtsformen. Eine
ausdrücklich als Delaware Limited Partnership errichtete Struktur wie USO oder
UNG fällt darunter.

Der US-Bundessteuerstatus als „partnership“ oder „grantor trust“ ersetzt den
deutschen Rechtstypenvergleich nicht. Bei USO/UNG folgt der Ausschluss bereits
aus der zivilrechtlichen LP-Form. Bei Statutory-/Grantor-Trusts folgt aus einer
US-steuerlichen transparenten Behandlung dagegen nicht automatisch eine
deutsche Personengesellschaft.

### 1.3 Teilfreistellung ist eine zweite, getrennte Frage

[§ 2 Abs. 6, 7, 8 und 12 InvStG](https://www.gesetze-im-internet.de/invstg_2018/BJNR173010016.html)
unterscheidet den Fondsbegriff von der Fondsquote:

- Aktienfonds: fortlaufend mehr als 50 % Kapitalbeteiligungen;
- Mischfonds: fortlaufend mindestens 25 % Kapitalbeteiligungen;
- maßgeblich sind grundsätzlich die Anlagebedingungen bzw. Satzung oder das
  vergleichbare konstituierende Dokument;
- Derivate, Forderungen und Beteiligungen an transparenten Partnerships sind
  keine qualifizierenden Kapitalbeteiligungen allein wegen ihrer wirtschaftlichen
  Aktienähnlichkeit.

Fehlt eine verbindliche Quote, ist 0 % Teilfreistellung die gesetzliche
Standardfolge. Das ist kein offener Klassifikationsfall. Ein Anleger kann nach
den gesetzlichen Nachweisregeln eine tatsächlich durchgehend erfüllte Quote
belegen; dafür wären aber vollständige periodengerechte Bestandsdaten des
gesamten Geschäftsjahrs erforderlich. Eine aktuelle Portfolioaufnahme genügt
nicht.

[§ 20 InvStG](https://www.gesetze-im-internet.de/invstg_2018/BJNR173010016.html)
bestimmt die Teilfreistellung. Ergänzend wurde das aktuelle
[BMF-Schreiben vom 24. November 2025](https://www.bundesfinanzministerium.de/Content/DE/Downloads/BMF_Schreiben/Steuerarten/Investmentsteuer/2025-11-24-anwendungsfragen-InvStG.pdf?__blob=publicationFile&v=4)
herangezogen.

## 2. Single-Asset-, Rohstoff- und Krypto-Trusts

Die SEC-Berichte zeigen für die geprüften Produkte jeweils einen rechtlich
separaten Trust/Pool, ausgegebene handelbare Anteile, Kapital mehrerer Anleger,
eine festgelegte passive Anlage- oder Indexstrategie, Vermögen für Rechnung der
Anteilinhaber und keine operative Geschäftstätigkeit. Das erfüllt den weiten
KAGB-Fondsbegriff.

Wesentliche Produktbelege:

- [GLD 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1222333/000143774925036305/gld20250930_10k.htm)
- [IAU 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1278680/000143774926006055/iau20251231_10k.htm)
- [SLV 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1330568/000143774926006059/slv20251231_10k.htm)
- [GLDM 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1618181/000143774925036313/gldm20250930_10k.htm)
- [PALL 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1459862/000199937126004881/pall-10k_123125.htm)
- [IBIT 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1980994/000143774926006058/bit20251231_10k.htm)
- [GBTC 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1588489/000119312526071956/gbtc-20251231.htm)
- [ETHE 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1725210/000119312526071965/ethe-20251231.htm)
- [BSOL 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/2045872/000119312526117404/bsol-20251231.htm)
- [DBC 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1328237/000119312526083563/dbc-20251231.htm)
- [DBB 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1383084/000119312526083547/dbb-20251231.htm)
- [GSG 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1332174/000143774926006060/gsg20251231_10k.htm)
- [WEAT 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1471824/000143774926006385/weat20251231_10k.htm)
- [BDRY 2024/25 Form 10-K](https://www.sec.gov/Archives/edgar/data/1610940/000121390025092470/ea0256815-10k_amplify.htm)
- [FXE 2024 Form 10-K](https://www.sec.gov/Archives/edgar/data/1328598/000095017025027270/fxe-20241231.htm)
- [CPER/US Commodity Funds 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1479247/000110465926021525/usci-20251231x10k.htm)
- [SVIX/VS Trust 2024 Form 10-K](https://www.sec.gov/Archives/edgar/data/1793497/000101376225004207/ea0230452-10k_vstrust.htm)
- [ProShares Trust II 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1415311/000119312526077441/d785470d10k.htm)

### Kein pauschaler Anlage-SO-Lieferanspruch

Bei GLD, IAU, SLV, GLDM und PALL können gewöhnliche Retail-Anteilinhaber nicht
einzelne Anteile nach eigenem Ermessen in Metall einlösen. Rücknahmen erfolgen
über autorisierte Teilnehmer und Mindestkörbe. Damit fehlt der für die
deutschen Gold-ETC-Fälle prägende individuelle Sachlieferungsanspruch.

Die ältere
[BFH-Entscheidung VIII R 7/17](https://www.bundesfinanzhof.de/en/entscheidungen/entscheidungen-online/decision-detail/STRE202110158/)
betraf zudem die frühere Rechtslage und einen konkret ausgestalteten Schweizer
Gold-ETF. Sie trägt keine pauschale Umqualifizierung sämtlicher
Edelmetall-Trusts in § 23 EStG. Xetra-Gold/EUWAX-Produkte mit dokumentiertem
individuellem Lieferanspruch bleiben separat `anlage_so`.

## 3. Closed-End Funds

Die SEC-Unterlagen belegen bei allen 22 Produkten eine registrierte
Closed-End-Investmentgesellschaft bzw. einen Investment-Trust. „Closed-end“
beschreibt den Rücknahme-/Kapitalmechanismus, beseitigt aber weder das
Kapitalpooling noch die festgelegte Anlagestrategie.

### Aktienfonds

- BXMX – [Prospekt/SEC](https://www.sec.gov/Archives/edgar/data/1298699/000119312518296103/d614442d497.htm)
- ETB – [Annual Report/SEC](https://www.sec.gov/Archives/edgar/data/1308927/000119312526081329/d17837dncsr.htm)
- EXG – [Annual Report/SEC](https://www.sec.gov/Archives/edgar/data/1379438/000119312525336951/d92028dncsr.htm)

Die Dokumente schreiben jeweils mindestens 80 % Stammaktien fest. Das reicht
für die Aktienfondsquote.

### Sonstige Fonds mit 0 % Teilfreistellung

AWP, CBA, EAD, EFR, EIM, EVV, FMO, HQL, JPC, MFD, MMU, NCZ, NMZ, NTG, RIF,
RNP, SRV, UTF und VGM bleiben Investmentfonds, haben aber keine verbindliche
Mindestquote von mehr als 50 % qualifizierenden Kapitalbeteiligungen. Gründe
sind je nach Produkt Anleihen, Kommunalanleihen, Loans, Preferreds,
Convertible-Strukturen, MLP-/Midstream-Beteiligungen oder ein gemischtes
Aktien-/Debt-Mandat.

Beispiele aktueller Primärbelege:

- [EIM 2025 Annual Report](https://www.sec.gov/Archives/edgar/data/1176984/000119312525299957/d67021dncsr.htm)
- [EVV 2025 Annual Report](https://www.sec.gov/Archives/edgar/data/1222922/000119312525129438/d16534dncsr.htm)
- [JPC 2025 Annual Report](https://www.sec.gov/Archives/edgar/data/1216583/000119312525230231/d938948dncsr.htm)
- [MMU 2025 Annual Report](https://www.sec.gov/Archives/edgar/data/886043/000113322825007762/wammf-efp16583_ncsr.htm)
- [NMZ 2025 Annual Report](https://www.sec.gov/Archives/edgar/data/1266585/000119312526006359/d36352dncsr.htm)
- [SRV 2025 Annual Report](https://www.sec.gov/Archives/edgar/data/1400897/000139834426002464/fp0096655-3_ncsrixbrl.htm)
- [UTF SEC filing](https://www.sec.gov/Archives/edgar/data/1275617/000119312525211588/d23969d424b2.htm)
- [VGM SEC filing](https://www.sec.gov/Archives/edgar/data/880892/000119312526210681/d116361dncsr.htm)

Die vollständige produktgenaue Quellenliste ist maschinenlesbar in
`PRODUCT_CLASSIFICATION_EVIDENCE` hinterlegt.

## 4. JEPI und JEPQ

Die aktuellen Summary Prospectuses belegen die verbindliche Equity-Policy und
die Begrenzung der ELNs:

- [JEPI Summary Prospectus 2025](https://www.sec.gov/Archives/edgar/data/1485894/000119312525247725/d66087d497k.htm)
- [JEPQ Summary Prospectus 2025](https://www.sec.gov/Archives/edgar/data/1485894/000119312525247756/d812991d497k.htm)

Auch wenn ELNs für Zwecke der US-Anlagepolitik als Equity Securities erfasst
werden, begrenzt das Dokument sie auf 20 %. Bei einer 80-%-Equity-Policy
verbleiben deshalb mindestens 60 % nicht-ELN-Equity. Die >50-%-Schwelle des
InvStG ist damit nicht nur aus aktuellen Holdings abgeleitet, sondern durch die
zulässigen Portfoliogrenzen abgesichert.

## 5. USO und UNG: Pragmatische Topf-2-Berechnung mit K-1/K-3-Prüfhinweis

Die aktuellen SEC-Jahresberichte bezeichnen beide Produkte ausdrücklich als
Delaware Limited Partnerships und beschreiben die jährliche US-Zurechnung von
steuerlichen Einkünften unabhängig von Ausschüttungen:

- [USO 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1327068/000110465926021501/uso-20251231x10k.htm)
- [UNG 2025 Form 10-K](https://www.sec.gov/Archives/edgar/data/1376227/000110465926021507/ung-20251231x10k.htm)

Zivilrechtlich und nach § 1 Abs. 3 Nr. 2 InvStG fallen USO/UNG nicht unter das
InvStG. Im strengen deutschen Rechtstypenvergleich kann für ausländische
Personengesellschaften eine anteilige steuerliche Jahresallokation
(Schedule K-1/K-3 über `taxpackagesupport.com` zzgl. deutscher
Überleitungsrechnung) maßgeblich sein, die ein IBKR-Flex-Query nicht enthält.
Gleichzeitig behandelt das BMF-Schreiben zu Einzelfragen der Abgeltungsteuer
(14. Mai 2025, Rz. 2–3) börsengehandelte LPs/MLPs im Steuerabzugsverfahren wie
Kapitalerträge nach § 20 EStG, und eine deutsche Bilanzüberleitung aus US-K-1-Daten
ist für Privatanleger praktisch kaum umsetzbar.

Das Tool rechnet realisierte Broker-PnL, Tageskurs-Deltas, Ausschüttungen
und sonstige ergebniswirksame Cash-Buchungen für die katalogisierten Produkte
USO und UNG deshalb pragmatisch in **Anlage KAP (Topf 2)** ein, damit Nutzer
einen vollständigen Steuerbericht erhalten. Beobachtete US-Quellensteuer auf
USO/UNG wird dagegen bewusst **nicht** automatisch auf Anlage KAP Zeile 41
angerechnet (bei US-PTPs drohen Einbehalte über der 25-%-Grenze des
§ 32d Abs. 5 EStG bzw. US-erstattungsfähige §-1446-Einbehalte). Gleichzeitig
weist das Tool jede betroffene ISIN im Bereich Prüffälle, im CLI-Bericht sowie
im TXT- und Excel-Export mit exaktem Einzelbetrag (Zeile 19 und Verlustanteil
Zeile 22) und K-1/K-3-Prüfhinweis aus, sodass der Betrag gegenüber dem
Finanzamt offengelegt oder bei einer K-1/K-3-Erklärung über den Steuerberater
centgenau herausgerechnet werden kann. Nicht katalogisierte `STK`/`LTD PART`-Titel
(wie einzelne börsennotierte MLPs) werden derzeit nicht automatisch als
Personengesellschaft erkannt.

## 6. Grad der Rechtssicherheit

Die implementierten Entscheidungen sind anhand geltender Gesetze,
BMF-Verwaltungsauffassung und produktspezifischer Primärdokumente begründbar.
Eine allgemeine Softwareklassifikation erzeugt jedoch keine Bindungswirkung
gegenüber dem zuständigen Finanzamt.

Für eine rechtlich bindende Vorabentscheidung zu einem konkreten, noch nicht
verwirklichten Sachverhalt ist eine verbindliche Auskunft nach
[§ 89 Abs. 2 AO](https://www.gesetze-im-internet.de/ao_1977/__89.html) in
Verbindung mit der
[Bindungsregel des § 2 StAuskV](https://www.gesetze-im-internet.de/stauskv/__2.html)
das einschlägige Instrument. Das ist die Grenze dessen, was „endgültig“ ohne
individuellen Verwaltungsakt bedeuten kann.

Diese Grenze führt nicht zurück zur Quarantäne: Die Software verwendet die
begründete Klassifikation und rechnet auch US-Limited-Partnerships pragmatisch
in Topf 2 durch, weist aber dort einen transparenten Prüfhinweis mit
Einzelbeträgen aus, wo K-1/K-3-Daten außerhalb des IBKR-Exports relevant sein
können.

## Nicht bearbeiteter Umfang

Auf ausdrücklichen Wunsch wurden CORP-, TTAX- und DE-Fondssteuer-Routing
(Punkt 6 des vorherigen Reviews) nicht geändert.
