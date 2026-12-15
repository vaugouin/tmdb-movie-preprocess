# Near-twin topics: review of the verdicts of 2026-12-15

TMDB-MOVIE-PREPROCESS-082. Process 84 judged 2,328 candidate pairs on the night of 2026-12-14 to 15: 1,723 "same", 414 "distinct", 191 "unsure". Merged, the "same" verdicts give 1,143 groups and delete 1,422 topics (`doc/sql/check-082-twin-verdicts-review-20261215.txt`). Every group was read; 1,060 need nothing. The cases below are the ones to settle before `TOPIC_TWIN_MERGE=1`.

How a decision is applied: **Detach X** writes `human` "distinct" on every "same" pair between X and the other members of its group, so X keeps its own topic (and the rest of the group still merges). **Keep** changes nothing. A `human` verdict is never judged again.

Each line carries a recommendation. Answer with the line numbers you want changed; the others are applied as recommended.

## 1. Clearly wrong (detach)

| # | Group (main) | Detach | Why |
|---|---|---|---|
| 1 | 161257 medieval | 326020 middle age (23) | Mostly "middle-aged" (midlife), not the Middle Ages; its French name says moyen âge |
| 2 | 189138 reformation | 191318 reform (17) | Political or social reform, not the Protestant Reformation |
| 3 | 160339 vinyl record | 15079 record (13) | A world record or a criminal record as often as a disc |

## 2. Groups of more than 6 keywords (not merged until split)

| # | Group (main) | Recommendation |
|---|---|---|
| 4 | 10950 shootout (9) | Keep shootout, shootouts, gunfight, gunfights, gun fight, gun battle. Detach 283874 shooting (mass shootings, filming), 180199 gun shooting (target practice), 209242 gunplay (stays alone) |
| 5 | 3202 con man (9) | Keep con man, conman, con artist, con artists, confidence artist, grifter. Detach 8207 crook (any criminal). 10454 swindler and 316076 fraudster leave the group but stay together |

## 3. Doubtful, recommended: detach

| # | Group (main) | Detach | Why |
|---|---|---|---|
| 6 | 282 video game | 173374 gaming | Also gambling and tabletop games |
| 7 | 9935 travel | 189092 journey | Often an inner journey |
| 8 | 9727 thief | 1621 robber, 372912 robbers | Robbery uses force; French names already differ (cambrioleurs) |
| 9 | 642 robbery | 14604 theft, 10261 stealing (stay together) | Same distinction: robbery is not theft |
| 10 | 184392 psychedelic | 157908 psychedelics, 215130 psychadelics (stay together) | The drugs, against a visual style |
| 11 | 15086 advertising | 1004 commercial, 2416 publicity | A commercial film; publicity is PR or fame |
| 12 | 9743 stranded | 9743 stranded leaves; shipwrecked, castaway, marooned stay together | Stranded is broader (breakdown, airport); the main becomes shipwrecked |
| 13 | 164400 labor union | 15137 union | Marriage, Union army, European Union |
| 14 | 11719 dirty cop | 11723 rogue cop | A maverick, not a corrupt one |
| 15 | 15365 held captive | 222334 confinement | Solitary confinement, lying-in |
| 16 | 272026 antiquity | 189119 ancient | Adjective: ancient evil, ancient curse |
| 17 | 10085 betrayal | 10202 treason | A political crime |
| 18 | 1803 drug addiction | 185974 substance abuse | Adds alcohol films |
| 19 | 4326 theater play | 294265 play | Children's play, games |
| 20 | 3741 talk show | 197715 talk | A lecture or a conversation |
| 21 | 6956 treasure hunt | 8783 scavenger hunt | A party game |
| 22 | 332 insect | 208736 bugs | Software bugs, listening devices |
| 23 | 160159 frame up | 162275 set up | Ambiguous |
| 24 | 10915 last will and testament | 41351 will | Willpower, free will |
| 25 | 295124 young girl | 238144 young daughter | A family relation |
| 26 | 156866 based on short story | 268132 based on short (197 works) | Probably "based on short film" |
| 27 | 4595 us army | 185454 us military | Navy, air force and marines too |
| 28 | 10039 racing | 890 races | Ethnic races |
| 29 | 278235 cannibalism | 162521 flesh eating | Zombies, flesh-eating bacteria |
| 30 | 164186 character study | 336633 figure study | Drawing the human body |
| 31 | 3979 hidden camera | 169079 candid camera | A prank format, against surveillance |
| 32 | 188991 drunkenness | 155718 intoxication | Drugs, poisoning |
| 33 | 275311 plot twist | 3874 twist | The dance |
| 34 | 192311 social class | 6069 class | A school class |
| 35 | 10360 prejudice | 6324 bias | Media bias, cognitive bias |
| 36 | 4433 conversation | 814 talking | Talking animals and objects |
| 37 | 192471 orchestra conductor | 2317 conductor | A train or bus conductor |
| 38 | 295694 drug addict | 164296 addict | Gambling and sex addictions |
| 39 | 270346 meta | 270346 meta | Meta-humour, the company; metafiction keeps its own topic |
| 40 | 178873 skateboarder | 228192 skater | Ice or roller skater |
| 41 | 189443 new wave | 384590 new wave music | "new wave" also tags the French New Wave |
| 42 | 178364 child custody | 15164 custody | Police custody |
| 43 | 2072 chauffeur | 215656 car driver | Any driver |
| 44 | 180491 cycling | 194268 biking | Motorcycling too |
| 45 | 182414 traffic | 182414 traffic (road traffic 3793 keeps its own topic) | Also trafficking |
| 46 | 10075 boot camp | 3777 training camp | A sports camp |
| 47 | 8468 crew | 199732 ship's crew | Film crew, gang |
| 48 | 199236 mad dog | 199236 mad dog | A nickname for a violent man |
| 49 | 161267 misadventure | 12011 hijinks | Pranks, not a mishap |
| 50 | 8406 street artist | 217807 street performer | Graffiti against busking |
| 51 | 171831 running away | 215061 fleeing | A runaway, against fleeing |
| 52 | 312677 existential crisis | 275950 life crisis | Midlife or personal crisis |

## 4. Doubtful, recommended: keep (the merge is right for a viewer)

| # | Group (main) | Member | Why it was flagged | Why keep |
|---|---|---|---|---|
| 53 | 2149 drug trafficking | drug dealing, drug deal | Street dealing is narrower | Same subject for a viewer |
| 54 | 263548 short film | 357154 short | Ambiguous alone | On TMDb it tags short films |
| 55 | 3070 mercenary | 188296 hired gun | Overlaps hitman | Mercenary is the usual sense |
| 56 | 8708 sketch | (main) | Also a drawing | Sketch comedy dominates |
| 57 | 1459 marriage proposal | 14983 proposal | Business proposals | Marriage dominates in films |
| 58 | 159558 snow skiing | 242898 alpine skiing | Narrower | Both are skiing |
| 59 | 291004 kidnapped | 234574 abducted | Alien abduction | Alien abduction has its own tag |
| 60 | 6362 turtle | 188460 tortoise | Land animal | Same for a viewer (tortue) |
| 61 | 179568 archaeological dig | 9032 excavation | Construction | Archaeology dominates |
| 62 | 3797 bicycle | 18185 bike | A motorbike | Bicycle dominates |
| 63 | 220546 touring | 313704 tour | Guided tour | Band tours dominate |
| 64 | 5708 gospel | 210421 gospel music | The Gospels | Music dominates |
| 65 | 209506 college freshman | 10519 freshman | High school | Same subject |
| 66 | 6780 medical examiner | 162716 pathologist | Not always forensic | Forensic dominates |
| 67 | 163795 recreational vehicle | 170124 camper | A person camping | The vehicle dominates |
| 68 | 195506 gags | 159812 gag | A mouth gag | Plural of the same tag |
| 69 | 14914 swinging | 244648 wife swapping | Swing dance | Same subject |
| 70 | 162724 scout | 7314 scouts | Military scout | Same tag, singular |
| 71 | 10237 aerial combat | 10399 dogfight | Dog fighting | Aircraft dominate |
| 72 | 10992 executioner | 7150 hangman | Narrower | Same subject |
| 73 | 191223 freaks | 174174 circus freak | Outcasts | Same subject |
| 74 | 193887 residential school | 337695 indian residential school system | Any boarding school | Indigenous sense dominates |
| 75 | 7617 drop-out | 249832 high school drop out | Narrower | Same subject |
| 76 | 15233 arsonist | 159319 pyromaniac | Narrower | Same subject |
| 77 | 208692 mountain man | 275983 fur trapper | Narrower | Same subject |
| 78 | 330280 road runner | 291545 cartoon roadrunner | The bird | The cartoon dominates |

Group and keyword ids were checked against the review file. The SQL that writes the decisions shows each pair before and after.
