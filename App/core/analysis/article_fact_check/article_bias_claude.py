import json
import os
from dotenv import load_dotenv
import anthropic

load_dotenv('/home/lorenzkort/LocalCode/nieuwschecker/App/core/.env')

client = anthropic.Anthropic(api_key=os.environ.get("CLAUDE_API_KEY"))

system_prompt = "/home/lorenzkort/LocalCode/nieuwschecker/App/core/analysis/article_fact_check/fact_checking_sys_prompt_EN.md"

prompt = """Check this article for bias and provide a detailed analysis of any potential bias present in the text"""

article_text = """

Over the past 24 hours, on July 10, 261 clashes were reported between the Ukrainian Defense Forces and Russian invaders on the front lines.
According to Ukrinform, this information is included in a Telegram report from the General Staff of the Armed Forces of Ukraine regarding the situation as of 8:00 a.m. on July 11.

The enemy carried out 105 airstrikes, dropping 291 guided bombs. In addition, the Russians deployed 7,360 kamikaze drones and carried out 2,822 artillery strikes, including 106 from multiple launch rocket systems.

The Defense Forces’ Air Force struck two areas where Russian forces were concentrated.

In the Northern Slobozhanshchyna and Kursk sectors, the invaders carried out two airstrikes, dropping five guided bombs, and conducted 47 shelling attacks, including three using MLRS.

In the Southern Slobozhanshchyna sector, the enemy attacked 12 times in the areas of Starytsia, Lyman, Kozacha Lopan, and toward Novovasylivka, Bilyi Kolodiaz, Izbytske, and Zarubynka.

In the Kupiansk sector, no Russian offensive actions were observed.

In the Lyman sector, Russian forces attempted to breach the defenses 23 times, attacking in the areas of Drobysheve, Ridkodub, and toward Chervonyi Stav, Borova, Lyman, Ozernyi, Dibrova, and Stavky.

In the Sloviansk sector, the enemy launched 29 assaults toward Kryva Luka, Rai-Oleksandrivka, Mykolaivka, and in the areas of Riznykivka and Zakitne.

In the Kramatorsk sector, Russian invaders carried out six attacks in the areas of Fedorivka Druha and toward Vasiutynske, Nykonorivka, and Tykhonivka.

In the Kostiantynivka sector, the enemy carried out 20 attacks in the areas of Kostiantynivka, Illinivka, Ivanopillia, Stepanivka, and Rusyn Yar.

In the Pokrovsk sector, the Defense Forces repelled 38 assaults by Russian troops in the areas of Toretske, Novomykolaivka, Novooleksandrivka, Hryshyne, Vasylivka, Kotlyne, Udachne, Molodetske, Sofiivka, and toward Vilne, Kucheriv Yar, Nove Shakhove, Matiasheve, Myrne, Novopavlivka, Shevchenko, and Serhiivka.

In the Oleksandrivka sector, the enemy launched two attacks in the Ternove area.

On the Huliaipole sector, Russian invaders carried out 18 attacks toward Olenokostiantynivka, Staroukrainka, Huliaipole, Sviatopetrivka, Kosivtseve, Vozdvyzhivka, Tsvitkove, Verkhnia Tersa, and in the Dobropillia area.

In the Orikhiv sector, the enemy launched a single assault toward Shcherbaky.

In the Prydniprovske sector, Russian forces did not conduct any offensive operations.

Read also: Nighttime attack on Kyiv: Injury toll climbs to 10
In the Volyn and Polissia sectors, no signs of the Russian army forming offensive groups were detected.

As reported by Ukrinform, the total combat losses of Russian troops since the start of the full-scale invasion of Ukraine, from February 24, 2022, to July 11, 2026, amount to approximately 1,417,770 personnel.

"""

# Create a message with a system prompt
message = client.messages.create(
    model="claude-sonnet-5",
    max_tokens=4096 * 2,
    system=open(
        system_prompt,
        "r",
    ).read(),
    messages=[
        {
            "role": "user",
            "content": article_text,
        }
    ],
)

# Extract the text content
for block in message.content:
    if block.type == "text":
        print(block.text)

# # Parse the JSON response
# try:
#     json_response = json.loads(response_text)
#     print(json.dumps(json_response, indent=2))
# except json.JSONDecodeError as e:
#     print(f"Failed to parse JSON: {e}")
#     print(f"Raw response: {response_text}")
