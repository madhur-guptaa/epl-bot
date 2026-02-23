import os
import sys

import psycopg2
from crewai import Agent, Task, Crew, Process
from crewai.tools import tool

# Add parent directory to path to allow importing config
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config


# ---------------------------------------------------------
# 1. Define the Custom Database Tool
# The @tool decorator registers this function so the LLM knows
# exactly when and how to use it.
# ---------------------------------------------------------
@tool("Query Live Order Book")
def query_order_book(team_name: str) -> str:
    """
    Queries the local TimescaleDB to get the absolute latest live order book
    spread for a specific EPL team.
    """
    # Note: 'market_type' column in asset_metadata contains the market question (e.g. "Will Arsenal win?")
    query = """
            SELECT m.event_title,
                   m.market_type,
                   m.outcome,
                   o.best_bid,
                   o.best_ask,
                   o.spread
            FROM epl_order_book o
                     JOIN asset_metadata m ON o.asset_id = m.asset_id
            WHERE m.event_title ILIKE %s
               OR m.outcome ILIKE %s
            ORDER BY o.time DESC
            LIMIT 1;
            """
    try:
        conn = psycopg2.connect(**config.DB_PARAMS)
        cursor = conn.cursor()
        search_term = f"%{team_name}%"

        # Now these two variables map perfectly to the two %s in the query
        cursor.execute(query, (search_term, search_term))

        result = cursor.fetchone()
        cursor.close()
        conn.close()

        if result:
            # Return the specific market question so the Agent knows CONTEXT
            return (f"Event: {result[0]} | Market: {result[1]} | "
                    f"Outcome: {result[2]} | Bid: {result[3]} | Ask: {result[4]} | Spread: {result[5]}")
        return f"No live order book data found for '{team_name}'."
    except Exception as e:
        return f"Database error: {str(e)}"


# ---------------------------------------------------------
# 2. Define the Specialist Agent
# ---------------------------------------------------------
forecasting_agent = Agent(
    role='Quantitative Sports Forecaster',
    goal='Determine the statistical baseline win probability of EPL teams and compare it to live Polymarket odds.',
    backstory='You are a ruthless quantitative analyst who relies strictly on mathematical data. '
              'You use live order book data to spot mispricings in prediction markets.',
    tools=[query_order_book],
    verbose=True,
    llm='gemini/gemini-2.5-flash-lite',
    allow_delegation=False  # We don't want this agent passing work to others
)


# ---------------------------------------------------------
# 3. Define the Trigger Task (The Wake-Up Call)
# ---------------------------------------------------------
def run_arbitrage_analysis(target_team: str):
    """
    This function acts as the Orchestrator. When your Layer 0 Python script
    detects a massive price drop, it passes the team name into this function
    to wake up the agent.
    """
    analyze_spread_task = Task(
        description=f"Pull the absolute latest live Polymarket order book data for {target_team}. "
                    f"Analyze the current spread. Is there sufficient liquidity and a tight spread to enter a trade?",
        expected_output="A short, structured quantitative note detailing the current market price and spread quality.",
        agent=forecasting_agent
    )

    crew = Crew(
        agents=[forecasting_agent],
        tasks=[analyze_spread_task],
        process=Process.sequential,
        verbose=True
    )

    result = crew.kickoff()
    return result


# --- Execution for Testing ---
if __name__ == "__main__":
    print("Waking up Layer 1 Agents...\n")
    # Simulate a trigger event where Layer 0 noticed heavy volume on Arsenal
    analysis = run_arbitrage_analysis("Manchester City")
    print("\n--- Final Agent Output ---")
    print(analysis)
