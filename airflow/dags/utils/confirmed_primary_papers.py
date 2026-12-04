"""
Primary papers confirmed by a person for DANDI datasets whose metadata names no
paper: the calls marked "primary" in find_reuse's review file,
primary_paper_confirmation/confirmed_primary_papers.json
(github.com/catalystneuro/find_reuse, commit e9989ab, 2026-10-26).

There, a model proposed a paper per dataset and a reviewer called each one
primary, not_primary or unsure (112 of the model's 159 picks were rejected);
only the confirmed ones are here. See docs/FIND_REUSE_PRIMARY_PAPERS.md.
utils/paper_resolution.py adds them as primary papers with source
"find_reuse_review" and relation "confirmed".

dandiset -> {doi: the reviewer's note, "" when none}. 86 datasets,
89 papers. To refresh from a newer commit, regenerate this dict from that
file (keep only "primary" calls) and update the commit above.
"""

from typing import Dict

SOURCE = "find_reuse_review"
RELATION = "confirmed"

CONFIRMED_PRIMARY_PAPERS: Dict[str, Dict[str, str]] = {'000020': {'10.1016/j.cell.2020.09.057': ''},
 '000021': {'10.1038/s41586-020-03171-x': ''},
 '000022': {'10.1038/s41586-020-03171-x': ''},
 '000056': {'10.1038/nn.3968': ''},
 '000060': {'10.1038/s41593-021-00840-6': ''},
 '000108': {'10.1126/science.adh9979': '', '10.3389/fnins.2022.871228': ''},
 '000149': {'10.1038/s41586-025-09235-0': ''},
 '000167': {'10.1371/journal.pbio.3002206': ''},
 '000173': {'10.1088/1741-2552/ac889f': ''},
 '000217': {'10.7554/eLife.58523': ''},
 '000223': {'10.1088/1741-2552/ac8765': ''},
 '000230': {'10.1016/j.crmeth.2022.100221': ''},
 '000232': {'10.7554/eLife.92620': ''},
 '000237': {'10.7554/elife.83289': ''},
 '000244': {'10.1016/j.neuroimage.2022.119735': ''},
 '000292': {'10.1093/gigascience/giac108': ''},
 '000293': {'10.1093/gigascience/giac108': ''},
 '000351': {'10.1126/science.abq6740': ''},
 '000485': {'10.1371/journal.pcbi.1013134': ''},
 '000486': {'10.1371/journal.pcbi.1013134': ''},
 '000540': {'10.1016/j.cub.2023.04.008': 'Paper title is named in the Dandiset title.'},
 '000541': {'10.1016/j.cell.2020.12.012': '',
            '10.1101/2020.07.07.192120': 'The title of this paper is listed in the Dandiset description.'},
 '000554': {'10.1126/scitranslmed.abj1441': ''},
 '000572': {'10.1038/s41593-023-01453-x': ''},
 '000620': {'10.64898/2026.01.27.702062': ''},
 '000628': {'10.1038/s41593-024-01631-5': ''},
 '000629': {'10.7554/elife.90944': ''},
 '000692': {'10.1038/nature06292': 'The link to the Nature article in the description corresponds to this paper '
                                   'DOI.'},
 '000698': {'10.1016/j.cub.2025.09.053': ''},
 '000701': {'10.1016/j.cub.2025.09.053': ''},
 '000702': {'10.1016/j.cub.2025.09.053': ''},
 '000703': {'10.1016/j.cub.2025.09.053': ''},
 '000705': {'10.1016/j.cub.2025.09.053': ''},
 '000706': {'10.1016/j.cub.2025.09.053': ''},
 '000707': {'10.1016/j.cub.2025.09.053': ''},
 '000708': {'10.1016/j.cub.2025.09.053': ''},
 '000711': {'10.1101/2023.02.14.528085': 'This preprint is the first user of this Allen Institute visual behavior '
                                         'dataset and describes it in detail, making it the appropriate primary '
                                         'paper.'},
 '000715': {'10.1016/j.cell.2020.12.012': ''},
 '000728': {'10.1038/s41593-019-0550-9': 'This paper is the standard reference for the visual coding Ophys dataset.'},
 '000776': {'10.1016/j.cell.2023.07.035': ''},
 '000932': {'10.1126/scitranslmed.adj7257': ''},
 '000940': {'10.1038/s41562-024-01983-9': ''},
 '000950': {'10.52202/079017-2439': 'The FALCON Benchmark has a dedicated primary paper.'},
 '000951': {'10.1038/s41586-024-07451-8': ''},
 '000957': {'10.1016/j.neuron.2025.08.030': ''},
 '000968': {'10.1117/1.nph.11.2.024208': ''},
 '000970': {'10.1016/j.neuron.2024.04.034': ''},
 '000978': {'10.1523/eneuro.0336-24.2025': ''},
 '001037': {'10.1038/s41586-024-07915-x': ''},
 '001044': {'10.1016/j.yebeh.2023.109120': '', '10.1038/s41597-025-05023-7': ''},
 '001046': {'10.52202/079017-2439': 'The Falcon benchmark has a dedicated paper. '},
 '001062': {'10.1038/s41467-024-54343-6': ''},
 '001063': {'10.1073/pnas.2410768122': ''},
 '001069': {'10.1371/journal.pone.0307906': ''},
 '001076': {'10.1126/scirobotics.adv4408': ''},
 '001097': {'10.1038/s41586-024-07916-w': ''},
 '001176': {'10.1016/j.celrep.2024.114808': ''},
 '001177': {'10.1093/brain/awaf312': ''},
 '001182': {'10.1038/s41586-020-2728-4': ''},
 '001188': {'10.1038/s41586-024-08193-3': ''},
 '001205': {'10.1016/j.cub.2024.10.053': ''},
 '001211': {'10.1101/2024.09.14.612514': ''},
 '001212': {'10.1109/tnsre.2025.3614867': ''},
 '001250': {'10.21203/rs.3.rs-6234254/v1': ''},
 '001289': {'10.1016/j.neuroimage.2022.119327': 'The Dandiset cites this paper via a link in the description. '},
 '001333': {'10.48550/arXiv.2407.17756': ''},
 '001345': {'10.1038/s41467-025-61020-9': ''},
 '001346': {'10.1038/s41467-025-61020-9': ''},
 '001353': {'10.1038/s41467-025-61020-9': ''},
 '001414': {'10.1073/pnas.2422069122': ''},
 '001419': {'10.1038/s41467-025-61020-9': ''},
 '001421': {'10.1038/s41467-025-61020-9': ''},
 '001430': {'10.1111/acel.14177': ''},
 '001435': {'10.1101/2025.02.13.638172': ''},
 '001442': {'10.1038/s41598-018-22181-4': ''},
 '001543': {'10.1038/s41593-026-02239-7': ''},
 '001544': {'10.1016/j.celrep.2024.114009': ''},
 '001552': {'10.7554/elife.98666': ''},
 '001569': {'10.1038/s41467-025-64856-3': ''},
 '001609': {'10.1038/s41586-025-08682-z': ''},
 '001635': {'10.21203/rs.3.rs-8154397/v1': ''},
 '001678': {'10.1162/IMAG.a.1066': 'This Dandiset references the paper title in the Dandiset title.'},
 '001688': {'10.7554/elife.110417': ''},
 '001767': {'10.1038/s41586-023-06492-9': ''},
 '001776': {'10.1101/2024.12.13.628359': ''},
 '001789': {'10.1523/jneurosci.1198-25.2025': ''}}
