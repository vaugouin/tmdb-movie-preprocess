# TMDB-MOVIE-PREPROCESS-084: mood keywords outside TMDb's tone batch, for review

TMDb's tone batch (ids 325761 to 325857, 97 keywords) is handled whole by `sql/migration-084-tone-batch.sql`. This file covers the other candidates: the one-word keywords kept as T2S topics, on 20 films or more, of which 40 % or more of the links land on films with 10,000 IMDb votes or more (2.5 times the 16 % of all keywords; the tone words sit at 45 to 75 %). Source: `sql/check-084-mood-keywords-20261219.txt`, section 5, 253 keywords, 78 of them in the tone batch, 175 here.

The share alone does not separate moods from subjects: *villain*, *MI6*, *wormhole* score as high as *cynical*. So each keyword was read and given a verdict (Claude, in the session of 2026-12-19):

- **mood**: an adjective of tone or state, which says how a film or a character feels, not what it is about (*cynical*, *tense*, *wistful*). It goes to `adjective`, topic 0, by `sql/migration-084-mood-candidates.sql`.
- **subject**: something a viewer asks a film to be about, including the emotions and traits named as nouns (*cruelty*, *hysteria*, *nihilism*, *bravery*). It stays a topic.
- **unsure**: Philippe decides. Not in the migration.
- **subject (not a mood; other issue)**: not a mood, but likely not a good topic either (film formats, production terms, studios, twins in another language). Out of the scope of -084; listed so that they are not lost.

**To review:** read the 57 "mood" rows and the 6 "unsure" rows. To keep a "mood" keyword as a topic, delete its line from the `VALUES` list of the migration (the last line ends with `;`); to drop an "unsure" one, add a line `(id),` there. Then run the migration (voie 2).

Counts: 57 mood, 6 unsure, 15 subject with another issue, 97 subject.

| ID_KEYWORD | Keyword | Share on well-known films | Films | Verdict | Note |
|---|---|---|---|---|---|
| 309974 | absurd | 0.43 | 1207 | **mood** |  |
| 200918 | angry | 0.53 | 318 | **mood** |  |
| 251667 | anxious | 0.57 | 356 | **mood** |  |
| 15208 | biting | 0.55 | 219 | **mood** |  |
| 324886 | bitter | 0.54 | 201 | **mood** |  |
| 34136 | blunt | 0.61 | 160 | **mood** |  |
| 290395 | casual | 0.45 | 180 | **mood** |  |
| 266753 | cautionary | 0.52 | 366 | **mood** |  |
| 270813 | clinical | 0.51 | 114 | **mood** |  |
| 315053 | critical | 0.47 | 303 | **mood** |  |
| 194998 | curious | 0.55 | 161 | **mood** |  |
| 33424 | cynical | 0.54 | 204 | **mood** |  |
| 305168 | depressed | 0.50 | 64 | **mood** |  |
| 232076 | desperate | 0.52 | 203 | **mood** |  |
| 201125 | detached | 0.43 | 120 | **mood** |  |
| 301096 | direct | 0.54 | 61 | **mood** |  |
| 199524 | disturbed | 0.62 | 229 | **mood** |  |
| 203493 | domineering | 0.53 | 95 | **mood** |  |
| 261264 | dreary | 0.55 | 187 | **mood** |  |
| 316241 | egotistical | 0.60 | 67 | **mood** |  |
| 311998 | furious | 0.66 | 41 | **mood** |  |
| 202760 | hopeless | 0.53 | 100 | **mood** |  |
| 201864 | hostile | 0.78 | 65 | **mood** |  |
| 202798 | insecure | 0.72 | 39 | **mood** |  |
| 269808 | introspective | 0.44 | 247 | **mood** |  |
| 230556 | ironic | 0.47 | 62 | **mood** |  |
| 276775 | irreverent | 0.50 | 105 | **mood** |  |
| 303310 | joyous | 0.61 | 158 | **mood** |  |
| 254167 | loving | 0.51 | 288 | **mood** |  |
| 162810 | macabre | 0.51 | 264 | **mood** |  |
| 244530 | malicious | 0.49 | 145 | **mood** |  |
| 197056 | meditative | 0.42 | 227 | **mood** |  |
| 256330 | mischievous | 0.64 | 121 | **mood** |  |
| 197582 | mysterious | 0.41 | 395 | **mood** |  |
| 208251 | nervous | 0.54 | 41 | **mood** |  |
| 201456 | paranoid | 0.51 | 156 | **mood** |  |
| 281445 | pathetic | 0.49 | 137 | **mood** |  |
| 157701 | psychotic | 0.52 | 165 | **mood** |  |
| 178895 | questioning | 0.46 | 221 | **mood** |  |
| 225219 | reflective | 0.42 | 352 | **mood** |  |
| 267876 | relaxed | 0.48 | 137 | **mood** |  |
| 315310 | reminiscent | 0.56 | 52 | **mood** |  |
| 625 | sadistic | 0.61 | 41 | **mood** |  |
| 225012 | satirical | 0.43 | 294 | **mood** |  |
| 319319 | sentimental | 0.52 | 349 | **mood** |  |
| 271944 | serene | 0.50 | 46 | **mood** |  |
| 276605 | serious | 0.51 | 122 | **mood** |  |
| 322255 | sinister | 0.62 | 141 | **mood** |  |
| 211659 | somber | 0.47 | 200 | **mood** |  |
| 190531 | speculative | 0.43 | 102 | **mood** |  |
| 288586 | stern | 0.45 | 20 | **mood** |  |
| 173971 | taunting | 0.46 | 112 | **mood** |  |
| 316832 | tense | 0.53 | 390 | **mood** |  |
| 210434 | thoughtful | 0.46 | 325 | **mood** |  |
| 205276 | vexed | 0.60 | 40 | **mood** |  |
| 263959 | vindictive | 0.75 | 59 | **mood** |  |
| 281659 | wistful | 0.53 | 117 | **mood** |  |
| 2968 | grave | 0.43 | 211 | unsure | a burial place (subject) or "serious" (mood) |
| 193897 | hard | 0.47 | 162 | unsure | vague (hard work? hard-boiled?) |
| 30 | individual | 0.64 | 42 | unsure | vague |
| 9457 | single | 0.45 | 75 | unsure | single parent, single life, or a record? |
| 10761 | superhuman | 0.52 | 33 | unsure | adjective, but names a subject (superpowers): kept as a subject unless you say otherwise |
| 240422 | wonder | 0.63 | 191 | unsure | tone word in TMDb's sense, but also "a sense of wonder" as a theme |
| 376301 | 007 | 0.96 | 27 | subject (not a mood; other issue) | franchise tag |
| 179430 | aftercreditsstinger | 0.80 | 553 | subject (not a mood; other issue) | production term |
| 267096 | boxe | 0.45 | 22 | subject (not a mood; other issue) | twin of "boxing" (French) |
| 359527 | dcamu | 0.65 | 20 | subject (not a mood; other issue) | franchise tag |
| 296852 | gastronomia | 0.75 | 24 | subject (not a mood; other issue) | twin of "gastronomy" |
| 274453 | illumination | 0.81 | 21 | subject (not a mood; other issue) | studio (Illumination) |
| 361867 | metrocolor | 0.45 | 31 | subject (not a mood; other issue) | film process |
| 361927 | panavision | 0.44 | 27 | subject (not a mood; other issue) | film format |
| 389622 | pixar | 0.77 | 39 | subject (not a mood; other issue) | studio |
| 361523 | prisão | 0.88 | 43 | subject (not a mood; other issue) | twin of "prison" (Portuguese) |
| 161184 | reboot | 0.52 | 130 | subject (not a mood; other issue) | production term |
| 362041 | réveillon | 1.00 | 20 | subject (not a mood; other issue) | twin of "new year's eve" |
| 776 | screenplay | 0.46 | 24 | subject (not a mood; other issue) | production term |
| 361716 | vistavision | 0.60 | 20 | subject (not a mood; other issue) | film format |
| 355701 | xmas | 0.44 | 27 | subject (not a mood; other issue) | twin of "christmas" |
| 256328 | 2030s | 0.77 | 22 | subject |  |
| 243676 | 2040s | 0.63 | 24 | subject |  |
| 2803 | affectation | 0.52 | 438 | subject |  |
| 272026 | antiquity | 0.58 | 43 | subject |  |
| 1395 | arena | 0.45 | 22 | subject |  |
| 8778 | atheist | 0.44 | 27 | subject |  |
| 155619 | attic | 0.54 | 37 | subject |  |
| 9849 | beating | 0.51 | 43 | subject |  |
| 1829 | beheading | 0.40 | 40 | subject |  |
| 12547 | billionaire | 0.44 | 71 | subject |  |
| 4197 | bite | 0.63 | 32 | subject |  |
| 3930 | bravery | 0.43 | 68 | subject |  |
| 14707 | brutality | 0.60 | 146 | subject |  |
| 15214 | buddy | 0.55 | 78 | subject |  |
| 156702 | capture | 0.42 | 24 | subject |  |
| 5165 | champagne | 0.40 | 20 | subject |  |
| 6217 | coercion | 0.45 | 20 | subject |  |
| 2246 | confidence | 0.52 | 21 | subject |  |
| 13001 | cowardliness | 0.69 | 42 | subject |  |
| 41380 | crucifix | 0.49 | 37 | subject |  |
| 14624 | cruelty | 0.49 | 73 | subject |  |
| 166611 | debauchery | 0.46 | 24 | subject |  |
| 4123 | embassy | 0.43 | 21 | subject |  |
| 2227 | evacuation | 0.41 | 44 | subject |  |
| 1653 | explosive | 0.42 | 48 | subject |  |
| 1812 | fbi | 0.44 | 352 | subject |  |
| 5090 | fool | 0.41 | 22 | subject |  |
| 9454 | frontier | 0.43 | 28 | subject |  |
| 158449 | hatred | 0.40 | 30 | subject |  |
| 160488 | hoodlum | 0.44 | 95 | subject |  |
| 6062 | hostility | 0.63 | 32 | subject |  |
| 5083 | hysteria | 0.40 | 30 | subject |  |
| 9031 | idealist | 0.59 | 22 | subject |  |
| 2051 | intelligence | 0.62 | 60 | subject |  |
| 1417 | jurors | 0.41 | 22 | subject |  |
| 2849 | key | 0.41 | 39 | subject |  |
| 2336 | ladykiller | 0.41 | 46 | subject |  |
| 167377 | lapd | 0.48 | 42 | subject |  |
| 3290 | laser | 0.46 | 28 | subject |  |
| 2251 | lie | 0.43 | 110 | subject |  |
| 725 | lovesickness | 0.43 | 70 | subject |  |
| 1700 | massachusetts | 0.42 | 69 | subject |  |
| 3431 | materialism | 0.41 | 27 | subject |  |
| 2158 | maze | 0.48 | 33 | subject |  |
| 2250 | menace | 0.54 | 24 | subject |  |
| 1310 | mentor | 0.46 | 46 | subject |  |
| 14555 | mi6 | 0.74 | 27 | subject |  |
| 161267 | misadventure | 0.62 | 21 | subject |  |
| 9789 | misfit | 0.42 | 45 | subject |  |
| 165288 | misogynist | 0.47 | 34 | subject |  |
| 2534 | missile | 0.52 | 31 | subject |  |
| 10364 | mission | 0.44 | 113 | subject |  |
| 1541 | nihilism | 0.43 | 51 | subject |  |
| 5585 | notebook | 0.45 | 20 | subject |  |
| 156022 | nypd | 0.42 | 33 | subject |  |
| 4210 | panic | 0.44 | 48 | subject |  |
| 1757 | passenger | 0.40 | 20 | subject |  |
| 5175 | petrol | 0.45 | 20 | subject |  |
| 208152 | pets | 0.57 | 121 | subject |  |
| 4812 | plan | 0.46 | 37 | subject |  |
| 230385 | plasticine | 0.42 | 24 | subject |  |
| 12974 | principal | 0.41 | 27 | subject |  |
| 3246 | prosecution | 0.49 | 37 | subject |  |
| 6259 | psychopath | 0.41 | 447 | subject |  |
| 207372 | quest | 0.40 | 99 | subject |  |
| 1522 | repayment | 0.58 | 33 | subject |  |
| 172504 | reverend | 0.46 | 28 | subject |  |
| 483 | riddle | 0.69 | 42 | subject |  |
| 4426 | sadism | 0.47 | 187 | subject |  |
| 13125 | sadist | 0.44 | 45 | subject |  |
| 8430 | safe | 0.52 | 27 | subject |  |
| 1965 | sandstorm | 0.46 | 24 | subject |  |
| 2466 | sarcasm | 0.64 | 25 | subject |  |
| 6278 | scholarship | 0.46 | 28 | subject |  |
| 41412 | sewer | 0.46 | 37 | subject |  |
| 1366 | shotgun | 0.42 | 105 | subject |  |
| 797 | showdown | 0.52 | 112 | subject |  |
| 10089 | slaughter | 0.43 | 54 | subject |  |
| 9740 | sociopath | 0.42 | 89 | subject |  |
| 1472 | starship | 0.55 | 29 | subject |  |
| 6241 | stupidity | 0.58 | 31 | subject |  |
| 2725 | sunlight | 0.45 | 20 | subject |  |
| 173977 | torment | 0.45 | 20 | subject |  |
| 1482 | trainer | 0.61 | 31 | subject |  |
| 2052 | traitor | 0.48 | 65 | subject |  |
| 12375 | transhumanism | 0.65 | 46 | subject |  |
| 396 | transporter | 0.59 | 29 | subject |  |
| 6059 | unsociability | 0.68 | 41 | subject |  |
| 193551 | vigilantism | 0.43 | 49 | subject |  |
| 3289 | villain | 0.71 | 361 | subject |  |
| 9990 | villainess | 0.42 | 36 | subject |  |
| 5569 | vomit | 0.50 | 30 | subject |  |
| 163699 | vomiting | 0.52 | 23 | subject |  |
| 11411 | wager | 0.42 | 31 | subject |  |
| 3417 | wormhole | 0.45 | 22 | subject |  |
| 2820 | wound | 0.43 | 30 | subject |  |
| 1873 | yuppie | 0.50 | 24 | subject |  |