# Kafka: Filosofi og design

**DET JOBBES HER -- ENDRINGER MÅ FORVENTES**

## Introduksjon

### TL;DR
Kafka en en teknologi som skal gjøre det enklere å kommunisere mellom
systemer.  Kjernen er at _asynkron_ kommunikasjon er enklere å
håndtere i et program / system enn _synkron_; det er enklere å sende
et brev enn å få tak i noen på telefonen.  Meldinger flyter i kanaler,
som (nesten alltid) er delt opp i mindre deler.  Mottakeren må selv
sjekke rekkefølgen.
Garantiene som gis må leses svært nøye for det er mange subtile
detaljer.

### Bakgrunn for Kafka
Kafka har sine røtter i Ken Birmans arbeider med systemet ISIS fra
slutten av 80-tallet; for detaljer se artikkelen *Reliable
communication in the presence of failures* av Kenneth P Birman og
Thomas A Joseph som de publiserte i ACM Transactions on Computer
Systems (TOCS) mai 1987.

Bakgrunnen forteller oss at ordet *deling* i beskrivelsen av Kafka
skal leses som *mekanisme for å formidle*.  Kafka betraktes best som
en kommunikasjonskanal.

Erfaringene fra ISIS var todelt:
- Asynkron kommunikasjon (i motsetning til synkron) var uovertruffen
  som programmeringsmodell, og
- Gitt grunnleggende asynkron kommunikasjon med *best effort* er det
  bedre å overlate til klientene å håndtere feil  enn å forsøke å
  løse det lenger ned.

Det aller beste eksempelet på synkron kommunikasjon--i vår
kontekst--er åpenbart TCP/IP.  Det er riktignok dekning for å si at så
lenge TCP bæres av IP er kommunikasjonen mellom to parter asynkron,
men vi skal gjøre en forenkling å si at TCP/IP er synkron.
Det betyr at det som sendes mottas "umiddelbart", og om det ikke tas i
mot så går det tapt (analogi: Hører du ikke etter i en telefonsamtale
går du glipp ava innholdet).  Alle som har studert _TCP/IP
Illustrated, Volume 2 -- The implementation_ (Wright & Stevens, 1994)
vet at både TCP og IP realiserer en viss asynkronit for å oppnå god
ytelse (med suksess, men med økt kompleksitet i feilhåndtering som
kostnad).

Synkron kommunikasjon mellom to parter inkluderer (implisitt) at
partene ikke bare er opptatt av data som kommuniseres, men også
hverandres "helse".  Om den ene går ned (eller kommunikasjonen brytes
av andre årsaker) så må den andre håndtere det.  

I enden av en TCP-forbindelse kan man ikke bare vente til den andre
kommer opp igjen; forbindelen må etableres på nytt.  
Feilhåndtering må gjøres på begge sider (selv om bare den ene
har feilet) og har man mange partnere er opprydding etter feil og
etablering av en ny delt tilstand svært komplisert.
Å etablere felles, delt tilstand i et system med mer enn én deltager
er et grunnleggende problem i system-design, og en kort introduksjon
kan man [finne på Medium.com](https://sachipcranasinghe.medium.com/evolution-of-consensus-algorithms-c1aa6de6c673).

Essensen er at det er ikke mulig å "se" forskjell på en
TCP-forbindelse som har gått ned, og en partner som har gått ned.  Det
vil si at 
håndtering av situasjonen må ta høyde for to veldig forskjellige
scenarioer på samme tid.  Det kompliserer situasjonen betydelig, og
ofte trekker man inn databaser (til pålitelig lager) selv om det er
tilstand og ikke data som skal lagres.  Et typisk eksempel på delt
tilstand er om en melding er mottatt eller ei; det er ikke
tilstrekkelig at den ene parten vet svaret.

Den vitenskapelige retningen som inkluderer å fastsette en felles,
delt tilstand mellom flere deltagere ble startet av Dijkstra i 1965
(!) med artikkelen _Solution of a problem in concurrent programming
control_.  

Sett fra litt høyde kan vi si at to prosesser / systemer som bruker
TCP/IP, de er ett system som kunne ha valgt en annen kanal.  De kunne
brukt delt minne, en fil, eller hva det måtte være.  Det er når en
løsning består av mer enn to komponenter at problemet oppstår: Hvilken
tilstand har de forskjellige elementene, og hva tror de andre om den.  

Som kjent sa Lampson (og siterte Wheeler) at *Any problem in Computer
Science can be solved  with another level of indirection*.  Kafka
tilbyr, med *another level of indirection*, et godt svar på det å
etablere en delt tilstand. 
Kafka er altså et middel for å oppnå enklere programvare.  Kafka er
postvesenet som bringer dine pakker frem; du bekymrer deg bare for å
få pakken levert i åpningstiden (som er et lokalt problem) så sørger
Kafka for å få den levert til mottakeren.
Analogien med postvesenet er ganske god: Du kan sende brev til mange,
og du kan motta fra mange, om mange tema samtidig.

La oss dvele med et poeng her: Kafka er altså designet for å konvertere
et globalt kommunikasjonsproblem til et lokalt.  Eller med andre ord:
Å bruke Kafka til noe annet er å re-introdusere problemene som Kafka
er designet for å løse.

Vi noterer i margen at (leverandøren) av Kafka ikke kan tilby atomiske
operasjoner rett og slett fordi det er umulig i alle de scenariene
hvor Kafka brukes.  At leverandøren har rutiner som heter *atomic*
endrer ikke saken.  Teorien er grundig diskutert av Skeen i *A
Quorum-based Commit Protocol* fra 1982; poenget er at man trenger å
gjøre antagelse om *bounded delay* for å få dette til (som er et annet
begrep for "hvor lang er en *time out*).


## Overordnet design av Kafka

Kafka har to grunnleggende designvalg.

Det første er at å sende en melding fra Alice til Bob er tre helt
adskilte steg:

0) Alice leverer meldingen til Kafka;
1) Kafka oppbevarer meldingen, og
2) Bob henter meldingen hos Kafka.

Legg merke til at ytelse ikke er nevnt her.  Kafka tilbyr ingen
garantier om ytelse!  Om ytelsen i en eller annen konfigurasjon er
god, så er det fint.  Men det inngår altså ikke i designet.  Faktisk:
Er ytelse viktig så er TCP mellom Alice og Bob flere størrelsesordner
traskere.  Videre, enhver som bruker Kafka vil vite at man når som
helst kan blokkere i minutter av gangen på grunn av rotering av
sertifikater, for eksempel.  Ordet *sanntid* kan ikke brukes om
systemer som beskrives med "blokkering minutter om gangen". 

Semantikken er meldingsutveksling, akkurat som IP.  Det vil si at vi
bygger en logist strøm av hendelser på toppen av en underliggende
plattform for meldingsutveksling.  Men mens IP kan dele dine data i
flere pakker, og TCP derfor MÅ forsøke å skjule det, så forenkles
Kafka kraftig av at pakker ikke under noen omstandighet skal deles.
Det vil si at når du som avsender får beskjed om at en pakke er
mottatt av Kafka, da er garantien at enten blir pakken mottatt i sin
helhet, eller ås blir det ikke mottatt i det hele tatt.
Men, naturligvis, siden Kafka bruker TCP (som deler pakker) kan Kafka
feile med en pakke halvveis levert; vi er her tilbake til hvor lang
en *time out* er.  Men designet er nå slik at du, som bruker, **ikke**
vil få levert en halv pakke.  Det gjør livet **ditt** enklere, som er
hele poenget med Kafka.

Når det gjelder kvalitet lover designet bare én ting: Meldinger bytter
ikke plass (Meldinger Alice har levert først, leveres først).  Legg
nøye merke til at garantien gjelder bare for hver enkelt avsender i
isolasjon.
Denne garantien kan brukeren velge å sette til side for å få bedre
ytelse; detaljer nedenfor.

Det andre er at meldinger sendes på kanaler uten mottaker.  Det vil
si, Alice kan ikke sende en melding til Bob.  Alice kan kun sende en
melding på en kanal hvor (hun håper) Bob plukker opp meldingen
senere.  At man i Kafka ikke kan sende en meldingen til "noen" gjør at
Kafka ikke behøver  realisere navnerom for mottakere; dette gir en
veldig forenkling av designet og bruken.

TCP/IP, eller riktigere IP, må i sin synkronitet navngi alle
mottakere.  Dette navnerommet heter _IP-adresser_ og vedlikehold av
det navnerommet er en hel industri.  Det er derfor et grunnleggende
valg i Kafka, både for ytelsen og designet, at mottakerne *ikke* er
kjent på sendetidspunktet.

Dette er analogt med posten: Du kjenner adressen men vet ikke hvem som
ender opp med brevet i hånden.  Skal du vite det må du gå til Bob med
det selv, og da går ytelsen tur sammen med deg.  Men her halter
analogien med Posten en smule, for at senderen ikke hvem hvem
mottakeren er, det betyr også at avsender ikke hvem hvor **mange**
mottakere det er; en melding kan leses av mange uten at senderen kan
hindre det.

Dette valget gjør også ansvaret for konfidentialitet flyttes til
utenfor Kafka.  Eller med andre ord: Det er ikke mulig inne i Kafka å
vite hvem som har tilgang til meldingene som blir sendt, og derfor kan
man heller ikke utveksle hemmeligheter (krypteringsnøkler).

I særdeleshet: Når man bruker TCP som transport, da legger man TLS på
toppen for å sikre at meldingene kun ankommer dit man har tenkt.
Denne muligheten er ikke til stede i Kafka, og bruk av Kafka til
konfidensiell informasjon må vurderes svært nøye.  Faktisk: Om
konfidensialitet er nødvendig, da må man kryptere selv.  Og, som
Needham pleide å si: om du tror kryptering er svaret har du ikke
forstått spørsmåplet.  Interesserte bes ringe PKI-teamet i PIT.
Eller med andre ord: Vurdering av (kompleksiteten ved)
ende-til-ende--kryptering mellom Alice og Bob bør være en naturlig del 
av design når Kafka benyttes.  Vi minner i den forbindelse om
lovkravene om kryptering  som finnes for kommunikasjon som inkluderer
data hjemlet i Politiregisterloven (som trolig dekker det meste av hva
Politiet driver med).

### Metadata
En integrert del av å arbeide med data, er å ha mekanismer for å
håndtere metadata.  Et typisk eksempel er at man oppgraderer
datastrukturen som sendes fra versjon 1 til 2.  Fordi man ønsker
flytende overganger må man ha en måte å "flagge" meldinger som enten
det nye eller det gamle formatet.  Støtte for dette er naturligtvis en
del av Kafka.

Med hver meldinmg kan man legge med en "header" som er en liste av par
av data (_key-value_ på utenlandsk).  Det betyr at koden på
mottakersiden skrives slik:
```
    if melding.header["versjon"] == "1":
		håndtere versjon 1
	elif melding.header["versjon"] == "2":
		Håndtere den nye versjon 2
	else:
		ERROR -- versjon som ikke er støttet
```
Vi understreker at "header" er tatt med i designet av Kafka fordi det
er åpnebart at det ikke øker kompleksitreten samtidig som enhver
seriøs løsning trenger én kanal til data og en annen til metadata
("header"-kanalen).

Derom man ikke ønsker å benytte _header_ og heller ha noen andre til å
sette verdien, og ikke teste på verdien man selv har satt men heller
på en verdi satt av andre, da kan man bruke skjema.  Funksjonaliteten
er identisk. 

Det er naturligvis ønskelig at enhver datatransport er så komprimert
som mulig.  Det er ingen grunn til å konsumere ressusrser unødig.
Men dette bør veies opp mot muligheten til feilsøking.  
For eksempel så vil det å utveksle en URL til en JPEG heller enn
JPEG selv gi en besparlse som kanskje er på 1:100.000.  Men å
konvertere ASCII til binær, det vil si gå fra `"antall": 42` (altså
JSON) til `0x0103A` (pluss referanse til et skjema som sier at
`{"antall": 0x01}`) er besparensen liten når man tar med  det å drifte
et skjema-veldle i tillegg. 
Men det er klart at om man har betalt for å arbeide, heller enn for å
oppnå resultatet, da er økt tidsbrukt og økt kompleksitet med
tilhørende økt behov for forvaltning et gode.
Her bør det også bemerkes at problemene som følger av å måtte dele
klasser er et Java-problem og det er greunnleggende feil å bruke
Kafka-skjema til å løse et språk-problem.

Et annet aspekt av metadata er system-begrenseninger, altså
begrensninger innført av den (lokale) realiseringen.  
Det er i designet til Kafka ingen begrensning på hvor store
pakkene kan være.  Men mens man med TCP/IP kan sende "uendelig"
med data fordi de konsumeres etterhvert--dersom mottakeren slutter
å lese vil senderen raskt bli blokkert når tilgengelig kapasitet i
(TCP)kanalen er fylt opp.  Fordi Kafka skal holde på alle
meldinger inntil de blir lest er det åpenbart at om antallet
uleste meldinger blir for stort, eller meldingene er for store, så
vil på samme måte de underliggende ressursene bli brukt opp.
Kafka vil da feile (trolig på sendersiden), men hvordan er ikke
klart.  Fordi dette er system-spesifikt må det stå i (den lokale)
dokumentasjonen hvordan situasjonen rapporteres slik at den kan
håndteres av sendere og mottakere.
	
### Kanaler

Den gunnleggende mekanismen for kommunikasjon, er at alle meldinger
sendes på én kanal.  Når Alice leverer meldingen til Kafka, må hun
angi hvilken kanal meldingen skal sendes på.  Kafka realiserer et
navnerom som er basert på "flate" strenger.  Kanaler har altså navn,
som er strenger ("dette er en kanal").  Det riktige bildet er at en
kanal er som en postboks hvor meldingene haver (og kan hentes).

Navgiving i distribuerte systemer er i seg selv et komplisert tema;
interesserte lesere henvises til "Names" av Roger Needham, kapittel 12
i boken "Distributed System", Sape Mullender (editor), 1993.

For at Alice og Bob skal kunne kommunisere gjennom Kafka må de 
ha en annen kanel for å utveksle navnet.  Altså: Kommnikasjon på Kafka
forutsetter at kunnumikasjon er mulig i en annen (parallell) kanal.

Garantien som ble nevnt over--at meldinger i én kanal ikke bytter
plass--gjelder utelukkende én kanal sett i isolasjon.  Sender man to
meldinger, én på hver kanal, så gjelder ikke garantien relasjonen
mellom meldingene (at de ble sandt på "samme" tid).  Igjen: Brev i
posten er en god analogi; sender man to brev til to mottakere "henger"
de ikke sammen for meldinger i Kafka er ikke sammenfiltret som om de var
underlagt kvantemekanikken :-).

Fordi Kafka kun har navngivning for kanaler (og ikke brukere) vil
enhver som har navnet på kanalen kunne lese fra den.  Dersom meldingen
er beregnet på Bob, men Charlie kjenner navnet på kanalen, så må en
mekanisme utenfor Kafka eksistere for å hindre Charlie fra å lese.

Tilsvarende vil enhver som kjenner navnet kunne skrive til kanalen.
Dette tilsvarter at enhver kan opprette en TCP/IP-forbindelse til
enhver adresse man kjenner til.  Bruken av brannmurer er for å
håndtere problemet, og at det er en hel industri forteller at
problemet er ikke-trivielt.

Videre, sammen med TLS for konfidensialitet, bruker vi i tillegg
_login_ (gjerne som SSO).  Det vil si at når vi kommuniserer synkront
stiller PIT med tre komplette og svært omfattende infrastrukturer:
Konfidentialitet, adressering, og autentisering.  Ingenting av dette
er innebygget i Kafka.

Det er på ingen måte konseptuelt uproblematisk at beskyttelse av et
system skjer utenfor systemet (og kan ikke verifiseres fra innsiden).
Som eksempel på det motsatte så har MS SQL Server støtte for å kunne
identifisere om kommunikasjonen til MS SQL Server er kryptert (altså
om systemene utenfor MS SQL Server har gjort jobben sin).
Vi skal ikke ta opp diskusjonen rundt _zero trust_ men noterer i
margen at med Kafka er det noen greier som det må snakkes om og oppnås
konsensus om.

Valget med kanaler som førsterangs borgere (og ikke adresser) gjør at
Kafka er enkelt å bruke, men det har, som nevnt, betydelige
implikasjoner for konfidensialitet, og skaper en umiddelbart uklarhet
rundt ansvar.

Hvilken mekanisme ektra-Kafka PIT har valgt er diskutert nedenfor.

### Deling av kanaler

For å oppnå bedre ytelse er det mulig å dele en kanal i, vel, flere
deler (_partitions_ på utenlands, om man ikke foretrekker norsk).
Fordelen med å dele en kanal i flere deler er at data kan flyte i
delene uavhengig av hverandre.  Det gir altså en mekanisme for å øke
ytelsen ved å strømme gjennom større deler av Kafka-installasjonen
samtidig.  Det understrekes at dette er et grep for økt kvalitet, og
som alt knyttet til kvalitet finnes ingen garantier.  Økt
mostandskraft (_robustness_ på utenlandsk) er en del av kvalitet.

En kanal (kan) splittes i flere deler slik at
data flyter gjennom systemet i flere uavhengige strømmer.  Det betyr
at et system hvor Kafka er implementert med  **N** servere vil oppnå
maksimal gjennomstrømming når data deles i (minst) **N** deler.  Dette
er system-spesifikk informasjon som naturligtvis kan endre seg i
systemetes levetid.  For eksempel vil det være usynlig for avsender om
to servere av en eller annen grunn kjører på samme (fysiske) maskin og
ytelsesfordelen går tapt.  At der er mulig å lage en implementasojn
som gjør en slik flytting av servere synlig, og dermed kompliserer
klienten dramatisk, endrer ikke saken.  Dersom en klient er avhengig
av å vite detaljer om plasseringen av servere, da er neppe Kafka
løsningen. 

Denne ytelsen kommer imidlertid med en pris: Garantien om at data
leveres i rekkefølge i en kanal gjelder utelukkende dersom kanalen
ikke deles.

Videre, bildet kompliseres ytterligere dersom man har flere lesere
(altså at både Bob og Charlie skal lese meldingene fra Alice på én og
samme kanal).

Hvilken del av en kanal en melding havner i, bestemmes ved at Kafka
kjører en _hash_-funksjon på _header_-verdiene.  Det betyr at like
headere gir at meldingene haver i samme del (ingen header gjøer at Kafka
isteden _hasher_ tidspunktet, som gir tilfeldig plassering).

Dersom en kanal er delt i flere deler, da kan man altså påvirke i
hvilken del en melding skal leveres.
Vi advarer må å bruke denne mekanismen.  Dersom meldingene skal spres
på en spesiell måte avhengig av innholdet er det enklere og derfor
bedre å bruke flere kanaler.

## Autentisering

I PIT har man valgt å veve Kafka tett sammen med Organa, og gjennom
det utnytte allerede eksisterende infrastruktur der.  Det betyr at
tilgang til, og bruk av Kafka forutsetter tilgang til Organa; vi
understreker at det ikker er nødvendig å kljøre i Organa for å bruke
Kafka, det er tilstrekkelig at man har tilgang til Organa (Detaljer
nedenfor). 
Mekanismen man bruker er Organas navnerom.  Settet av mottakere er
begrenset til den som har tilgang til navnerommet.  Om dette
tilfredsstiller lovens krav til konfidensialitet, det skal vi notere i
margen at bør diskuteres.

Fordelen, for brukere, med å knytte Kafka og Organa sammen, er at man
blir en liten fisk i havet.  Når Organa er nede da er Kafka nede, og
det er ingen som bryr seg om at din lille applikasjon også er nede;
_Good for you_.

Men, som vi skal se, det er ikke nødvendig å *kjøre* i Organa for å
bruke Kafka, det er tilstrekkelig at den som kjører kan autentisere
seg i Organa.
Videre, fordi Kafka selv kjører i Organa er det nødvendig å kunne
kommunisere med Organa for å kunne bruke Kafka.
I praksis betyr det at både Alice og Bob må kunne oprette en
forbindelse til en tjeneste som kjøre i Organa; dette har, blant
annet, med brannmurer å gjøre.

Knytningen til Organa kommer tilsyne også andre steder, men det skal
vi komme tilbake til.

## Semantikk
Som først bevist av Fischer, Lynch, og Paterson i artikkelen
*Impossibility of Distributed Consensus with One Faulty Process* fra
1985 så er *exactly once*-semantikk ikke uten videre mulig å
realisere.
Oversatt til hverdagen så er resultatet  at for at flere parter skal
kunne bli enige om hvilke meldinger som er lest av hvem, så må man se
bort fra en del feil som kan inntreffe (et annet ord for dette er
antagelser).  Mange av dem er helt fornuftige, men det er klokt å vite
at man legger dem til grunn.

Det betyr, i praksis, at når vi designer et system rundt Kafka må vi
velge mellom: 
- Alle meldinger blir lest **minst én gang**, eller
- Ingen melding leses **mer enn én gang**.
Du må med andre ord **enten** realiseres en mekanisme for å oppdage og
håndtere manglende meldinger, **eller** en mekanisme for å håndtere
duplikater. Heldigvis tilbyr Kafka *mekanismene* som gjør det mulig
for deg å lage den løsningen som passer ditt system best.  Legg her
merke til at det (kun) er et spesialtilfelle når vi har én sender og
én mottaker.

Dette er akkurat som i TCP/IP.  Om senderen får beskjed om at
forbindelsen er brutt, da er det umulig å vite om det siste man sendte
kom frem eller ei (altså hvor langt vinduet har kommet; se kapittel 25
og utover i _TCP/IP Illustrated_).  Senderen er altså blokkert (kan
ikke anta noe).  Tilsvarende, mottakeren som nettopp har mottatt data
over en forbindelse som blir brutt vet ikke om senderen fikk beskjed
om at data var mottett eller ikke.  Begge sider er derfor blokkert --
ikke i mangel på data men mangel på en veldefinert delt tilstand.

CAVEAT EMPTOR: Om noe system tilbyr atomiske transaksjoner som
involverer systemer og/eller moduler som kjører på HW som kan feile
uavhengig av hverandre, og særlig om de er knyttet sammen med
pakkebasert nett (_aka_ TCP/IP) bør man lese det med liten skrift
veldig, veldig nøye.

## Feil
Vi starter med å se bort fra den grunnleggende katastrofen at Kafka
*Per Se* får en feil (utraderes).  Det vil si at tap av meldinger som
en følge av feil i Kafka, det rubriseres under *Shit happens*.
Vi får trøste oss med at den som tror det ikke kommer til å skje
mangler innsikt og erfaring.  Men vi gjør en eksplistt *antagelse* om
at det ikke skjer (på vår vakt).  Og vi noterer antagelsen i vår
dokumentasjon og får eieren til å akseptere den og sette
tilfredstillende krav til PIT om driften av Kafka.

Men i forlengelsen av det vi skrev over om tap av data i TCP/IP, så
selv om vi antar at Kafka ikke taper data (som er bekreftet mottatt)
så kan en kafka-server (internt i Kafka) gå ned akkurat i det en
melding er mottatt men før den er sikret.  At man også i PITs
implementasjon har mer enn én server viser at man er fullt klar over
at feil kan inntreffe også internt i Kafka.
Dette manifisterer seg med at forbindelsen til Kafka brytes etter at
en melding er sendt, men før bekreftelsen er mottatt.  Senderen kan nå 
ikke vite om meldingen lå "i køen" i TCP eller var levert.  Om det er
viktig at ingen meldinger leveres mer enn én gang, da er senderen
blokkert inntil videre.

Vi noterer i margen at senderen lett løser dette med å sette "Kanskje
duplikat" i _header_ og kontakte Kafka på nytt og sende uten mer
om-og-men.  Kompleksiteten skyves nå til mottakeren.

I det videre skal vi altså anta at Kafka Per Se er oppe.

Den store fordelen med Kafka er at feilene hos Alice og Bob er
uavhengige; det er ikke som med TCP/IP at om den ene går dned får den
andre problemer.  Men det betyr også at det bryter med filosofien i
Kafka, og derfor skaper problemer fra både Alice og Bob, dersom
designet av løsningen knytter Alice og Bob sammen.  Altså at Bob antar
at Alice skal håndtere feil på en spesiell måte.  Livet for begge
parter er enklere om de begge gjør sitt beste; feilene er da enklest å
håndtere. 

Om vi ser på Alice først.
Feil på sendesiden kan oppstå på to forskjellige steder i
kontrollflyten:

0) En melding kan feile før den ankommer Kafka (altså på vei mellom
Alice og Kafka), eller
1) Svaret på at meldingen er mottatt i Kafka kan bli borte.

Legg merke til at både 1 og 2 kan være et resultat av at Alice selv
går ned.  For eksempel blir fjernet uten forvarsel av Organa som et
resultat av en OutOfMemory-feil; det understrekes at dette er normale
hendelser som må håndteres med ordinære mekanismer.

Hvilke feil Alice kan få, avhneger av hvilke svar hun vil ha.  Konkret
så har hun tre muligheter.

0) Send avgåde og håp på det beste.  Ytelsen her er den beste;
1) Få beskjed når meldingen er mottatt hos Kafka (og om intern feil i
Kafka ikke inntreffer, da er den trygg, det vil si vil bli levert),
eller 
2) Vent til meldingen har spredt seg til hele Kafka-installasjonen
(hva den nå måtte være).  Dette gir åpenbart dårligst ytelse.

Hva man velger avhenger av om garantien "mottatt av Kafka" er
tilstrekkelig eller ei.  Dette er altså et spørsmål om kvalitet på de
data man opererer på.

Dette henger også sammen med hvilken antagelse man gjør om Kafka Per
Se.  Vi er av den oppfatning at Kafka er infrastruktur og derfor
oppe.  Om infrastukturen går ned, ja da risikeerer man å tape data.

I det siste tilfelle er det umuglig å vite om meldingen ble mottatt men
kvitteringen ble borte, eller om meldingen faktisk ikke kom frem.  Hva
man velger å gjøre avhenger nå av stragegien man har valgt å følge
(som diskutert over):

- Enten at ingen meldinger skal bli borte og meldingen skal sendes på
  nytt, eller
- Ingen melding skal leses mer enn én gang, og meldingen skal ikke
  sendes på nytt.
  
Alternativt kan man vente til Kafka igjen blir tilgjengelig, undersøke
hvordan det gikk men den siste meldingen, og så enten sende den (på
nytt) eller ikke gjøre det.  Legg merke til at ytelsen nå forsvant ut
med badevannet.

Det kan ikke understrekes tilstrekkelig at Kafka er designet for å
gjøre system-design med mye deling enklere (mange sendere og
mottakere).  Fordi garantiene som gis er kraftige er ikke ytelsen
god.  Enhver kan sende fra Alice til Bob med TCP mye raskere enn Kafka
kan levere en pakke fra Alice til Bob.

## Mottak av meldinger

Vi skal se nærmere på hvordan både sender og mottaker kan, om de
ønsker, forholde seg til at en kanal har deler.  Og tilsvarende: Hva
som skjer med rekkefølgen på meldinger i kanaler som har flere deler

Meldinger i Kafka er som brev i en kø, og de flyter **i rekkefølge**
gjennom systemet.  Men farten i én del av en kanal kan være anderledes
enn i en annen del.  Det betyr:
- Om du leser fra én (1) del av en kanal, da vil de meldingene du moattar
  være i rekkefølge, men du får bare en del av meldingene (altså ikke
  alle), og
- Om du leser fra flere deler, og selv om rekkefølgen i hver del er
  riktig, må du selv passe på rekkefølgen når du "slår delene sammen".

Her er et eksempel (kjørt i PITs infrastruktur).  Det er to sendere
til en kanal med to deler, og én mottaker som leser fra kanalen
(og derigjennom begge delene).  
Innholdet i meldingen er tidspunktet for sending og en teller.
Utskriften lages av mottakeren, og er tidspunktet ved mottak, hvilken
del melingen kom fra, og hva den inneholdt (gjntar at dette er
resultatet av en kjøring i PITs infrastruktur):

```
2023-02-21-06:51:36: 2023-02-21-06:43:10 (1) Teller=375
2023-02-21-06:51:39: 2023-02-21-06:43:10 (1) Teller=376
2023-02-21-06:51:41: 2023-02-21-06:43:10 (1) Teller=377
2023-02-21-06:51:45: 2023-02-21-06:40:18 (0) Teller=30
2023-02-21-06:51:47: 2023-02-21-06:40:20 (0) Teller=31
2023-02-21-06:51:49: 2023-02-21-06:40:20 (0) Teller=32
```
To viktige observasjoner:
- Skiftet fra å lese fra én del til den andre gikk uten særlig
  forsinkelse (et par sekunder), og
- Melding 30 er nesten tre minutter eldre enn melding 377.

Når vi deler en kanal opp i, vel, deler så må mottakeren, dersom
ordning er viktig, implementere en mekanisme for å håndtere det.  Det
er enettopp derfor meldingene kommer med en _header_.  Denne er ment å
brukes til akkurat dette.  Eller med andre ord: Kafka tilbyr ikke
ordning på tvers av deler fordi en mekanisme er på plass for å
håndtere det.

Situasjonen med én sender og én mottaker er et spesialtilfelle.  
Dersom en kanal mellom to er delt opp (noe man bør ha gode grunner 
for å gjøre) vil Kafka forsøke å levere meldinger i samme rekkefølge 
som de ble levert.  Men ved feil i den ene delen er tilstanden for 
siste melding ukjent og duplikatkontroll nødvendig hos mottakeren 
(for eksempel i biblioteket; sjekk dokumentasjonen i biblioteket 
du bruker).

Ikke glem at det er designeren av systemet som velger å dele en kanal
i flere deler for å oppnå ett eller annet.  Ingenting er gratis, og
oppdelingen fører til kostnader.
Som alltid: Man kan ikke både spise og beholde kaken.

## Konfigurasjon

Et system som Kafka--det vil si et distribuert system med avanserte
protokoller for vedlikehold av tilstand--vil alltid ha svært mange
brytere man kan skru på.  Dessverre eksponeres for mange av disse til
brukerne.  Det gjør at Kafka virker vanskelig å ta i bruk; man bes ta
stilling til tekniske aspekter man ikke forstår rekkevidden av.  Vi
for vår del er tilhenger av at det bør tilbys et rimelig sett av
_default_ verdier (som ligger midt på treet i alle henseender) og så
gi en detaljert beskrivelse av hvordan systemet er satt opp.  Dersom,
og kun dersom, en team finner at det som tilbys ikke dekker behovet,
da kan tamet sette seg inn i detaljene og be om noe annet.  For
eksempel så burde alle kanaler være delt i to deler.  De som **må** ha
noe annet, de har helt spesielle behov de får finne ut hvordan det
gjøres

Det er også enklere å skrive dokumentasjon når man kan fokusere
utelukkende på oppsettet som er valgt og ikke måtte svinge innom alle
andre muligheter som eksisterer.

# Konklusjon

Kafka er et utmerket verktøy om man ønsker å forenkle kompliserte
systemer.  Et stort system med mange komponenter hvor data flyter "på
kryss og tvers" er svært vanskelig å få til å kjøre stabilt; feil ett
sted må håndteres mange andre steder.  Kafka løser denne floken.

Når data skal flyte fra ett domene til et annet (fra ett team til et
annet) tilbyr Kafka transport av data uten å belemre sidene med å
måtte håndtere den andres feilsituasjoner.

SPOR er et godt eksempel.  Mer enn 20 systemer sender meldinger.  Noen
sender eh håndfull meldinger om dagen mens andre sender millioner.
Noen sender jevnt og trutt mens andre sender støtvis med titusenvis i
hvert støt.  Når meldingene først er mottatt skal de gjennom en rekke
steg før de ender opp i en datbase.  Heller enn ett stort system er
løsningen nå brukket opp i flere deler og data flyter fra ett steg til
neste med Kafka som logisk isolator mellom dem.  Å kunne modifisere én
del av totalen uten å påvirke resten gir store designmessige
fordeler.  Særlig: Vi har flere anvendelser av å kunne hekte på en ny
leser mellom to steg uten å forstyrre; altså at data som skal fra A
til B nå også leses av C uten at hverken A eller B vet om det
(påvirkes). 

Kafka kan ikke tilby konfidensialitet--det skyldes at mottakeren
ikke er kjent på sendetidspunktet og man vet derfor ikke hvem som skal
motta en krypteringsnøkkel--og i forlengelsen heller ikke
autentisering og autorisasjon.  I PIT har man valgt å knytte adgang
til Kafka til å ha adgang til Organa.  Men man behøver ikke kjøre i
Organa for å bruke Kafka, det er tilstrekkelig å ha tilgang.  Detaljer
om dette kommer i en anne artikkel

Kafka er ikke designet for ytelse, og har derfor heller ikke god
ytelse.  Alt snakk om ytelse forutsetter at man sammenligner med noe.
Kafka er en infrastruktur for kommunikasjon akkurat som TCP, og det
derfor rimelig at de to holdes mot hverandre.  Det er utklassing.  Men
dersom man sammenligner med å bruke transaskjoner i en database, da
vinner Kafka lett.  Så, som alltid, kontekst er alt.

Akkurat som TCP er Kafka helt uegnet i systemer med krav til sanntid.
