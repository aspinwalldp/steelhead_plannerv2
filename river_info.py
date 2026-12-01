import streamlit as st
import pandas as pd
import pydeck as pdk

try:
    from streamlit_geolocation import streamlit_geolocation
except ImportError:
    streamlit_geolocation = None

# Registry and researched profiles retained from the River Info source.
DATA = [
  {
    "name": "Coos / Millicoma",
    "description": "Private timberlands restrict public access; no winter fly/spey logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.056,43.476,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Coquille River - North Fork (near Myrtle Point)",
    "description": "December winter steelhead opener; no winter fly/spey logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.107778,43.068056,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Coquille River - Main",
    "description": "December winter steelhead opener; slow early 2026 start reported.",
    "region": "Southern Oregon",
    "coordinates": "-124.147048,43.065665,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "New River (Floras/New River Pair)",
    "description": "Coastal stream paired with Floras Creek; no winter spey CFS logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.458446,43.000664,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Floras Creek (Hwy 101 south of Langlois)",
    "description": "South Coast registry entry; no winter spey CFS logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.452081,42.916036,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Coquille River - South Fork",
    "description": "December winter steelhead opener; no winter fly/spey logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.0707,42.8915,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Sixes River",
    "description": "Also serves as Elk River basin index. Spey swinging noted; closes Mar 31.",
    "region": "Southern Oregon",
    "coordinates": "-124.4825,42.816944,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Elk River",
    "description": "No USGS gauge; call hotline (541) 332-0405. Fly sweet spot 3-5 ft (~5 ft and dropping ideal). Clears 1-2 days post-storm; Feb-Mar wild peak.",
    "region": "Southern Oregon",
    "coordinates": "-124.4028,42.7389,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Elk River (Elk River Hatchery)"
  },
  {
    "name": "Rogue River - near McLeod",
    "description": "Upper Rogue near Cole M. Rivers Hatchery; dam releases often stay clear during lower-basin blowouts. Late peak Feb-Apr.",
    "region": "Southern Oregon",
    "coordinates": "-122.715041,42.655404,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Rogue River",
    "description": "Lower Rogue (RM 5-37). Earliest winter fish Dec-Jan; 13 ft 8-wt spey, T8/T11 tips, inside edges. Clarity tied to Illinois River.",
    "region": "Southern Oregon",
    "coordinates": "-124.062,42.592778,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Rogue River (Agness / USGS 14372300)"
  },
  {
    "name": "Rogue River - Dodge Bridge near Eagle Point",
    "description": "~2,500 cfs ideal for shorter winter spey floats (T11/T14 + Intruders); artificial flies/lures only Shady Cove to Dodge Bridge through Dec 31.",
    "region": "Southern Oregon",
    "coordinates": "-122.842820,42.524847,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Rogue River - Raygold near Central Point",
    "description": "Upper-middle Rogue gauge; late-winter fish build Feb-Apr.",
    "region": "Southern Oregon",
    "coordinates": "-122.99,42.44,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Rogue River - Grants Pass",
    "description": "Middle Rogue winter steelhead (Jan-Mar). Prime 3,000-4,000 cfs; swing/wade 1,500-3,000 cfs; low ~1,200 cfs.",
    "region": "Southern Oregon",
    "coordinates": "-123.317836,42.430396,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Rogue River - Grants Pass (Variant / USGS 14361500)"
  },
  {
    "name": "Pistol River (Pistol River Loop Rd)",
    "description": "Southwest Zone coastal winter steelhead stream; limited bank access.",
    "region": "Southern Oregon",
    "coordinates": "-124.39555,42.27222,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco - Nook Bar",
    "description": "Upper Chetco access bar; drought-year indicator-fly boundary extends from RM 2.2 to Nook Creek.",
    "region": "Southern Oregon",
    "coordinates": "-124.157917,42.145817,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco - Miller Bar",
    "description": "Upper Chetco holding water and boat launch.",
    "region": "Southern Oregon",
    "coordinates": "-124.178583,42.139333,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco River",
    "description": "Fishable below 4,000 cfs; ideal below 3,000 cfs. Mid-Dec to Mar 31 (peak mid-Jan to Feb). Rogue-South Coast validation required.",
    "region": "Southern Oregon",
    "coordinates": "-124.187311,42.123443,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Chetco River (near Brookings / USGS 14400000)"
  },
  {
    "name": "Chetco - Alfred A. Loeb State Park",
    "description": "Classic Chetco steelhead drift and bank access above North Fork.",
    "region": "Southern Oregon",
    "coordinates": "-124.187967,42.112467,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco - Social Security Bar Boat Launch",
    "description": "Key lower Chetco steelhead bar and drift takeout.",
    "region": "Southern Oregon",
    "coordinates": "-124.226999,42.064643,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Winchuck River (Winchuck Valley Ref)",
    "description": "Modest wild winter steelhead below Wheeler Creek; limited bank access.",
    "region": "Southern Oregon",
    "coordinates": "-124.153911,42.028726,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Klamath River",
    "description": "2,630 cfs clear / 5,100 cfs rising (Nov 2026); 1,320 cfs wadeable swing reference.",
    "region": "Southern Oregon",
    "coordinates": "-123.5345,41.3034,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Trinity River",
    "description": "Lower Trinity gauge station.",
    "region": "Southern Oregon",
    "coordinates": "-123.673628,41.049824,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Trinity River",
    "description": "~300 cfs low/clear post-pulse winter fly conditions (Feb 2026); check TRRP releases.",
    "region": "Southern Oregon",
    "coordinates": "-122.801111,40.724722,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Siletz River",
    "description": "Town loop float and beyond; 7-8 wt switch/spey. Guide tables: 4-6.5 ft. First confirmed Nov 15-16, 2026 winter fish.",
    "region": "Central Oregon",
    "coordinates": "-123.8873,44.7151,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Siletz River (at Siletz / USGS 14305500)"
  },
  {
    "name": "Alsea River",
    "description": "Pool-and-run structure ideal for swung flies. Guide tables: 3.5-6.5 ft at Tidewater. Early hatchery Nov-Apr.",
    "region": "Central Oregon",
    "coordinates": "-123.831778,44.385954,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Alsea River (Tidewater / USGS 14306500)"
  },
  {
    "name": "Siuslaw River",
    "description": "Guide tables: 4-7 ft at Mapleton. Winter steelhead Jan through mid-Apr wild broodstock.",
    "region": "Central Oregon",
    "coordinates": "-123.883166,44.062343,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Umpqua River Main",
    "description": "Big-water February fishery (Elkton to Sawyers Rapids and Bunch Bar). Guide tables: 4-8 ft (~6 ft optimal).",
    "region": "Central Oregon",
    "coordinates": "-123.555373,43.585944,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "North Umpqua River",
    "description": "Closed to steelhead through Nov 30, 2026 (verify Dec 1 status). Steamboat + NF Copeland ~2,000 cfs heuristic; swung sculpins/streamers.",
    "region": "Central Oregon",
    "coordinates": "-123.411544,43.270967,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "North Umpqua River (Winchester / USGS 14319500)"
  },
  {
    "name": "Necanicum River",
    "description": "Early hatchery run mid-Nov to early Feb; wild run mid-Jan to Mar.",
    "region": "Northern Oregon",
    "coordinates": "-123.922414,46.001583,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Nehalem River",
    "description": "Wild-only mainstem; clears slowest on North Coast. Upper river CLOSED to all angling (late Nov 2026); fish below Elsie bridge.",
    "region": "Northern Oregon",
    "coordinates": "-123.755405,45.703999,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "North Fork Nehalem",
    "description": "Earliest North Coast hatchery winter steelhead (late Nov-Jan) plus later wild broodstock; new Weyerhaeuser permit access below hatchery.",
    "region": "Northern Oregon",
    "coordinates": "-123.7745,45.6614,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Wilson River",
    "description": "Hwy 6 bank access; wild-broodstock hatchery run peaks with Feb-Mar wild fish. Flashy hydrograph.",
    "region": "Northern Oregon",
    "coordinates": "-123.725121,45.475940,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Trask River",
    "description": "Tillamook basin overflow option; verify closures above Milepost 7.",
    "region": "Northern Oregon",
    "coordinates": "-123.710397,45.446218,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Tillamook River (Variant / Yellow Fir Rd)",
    "description": "Tillamook Bay tributary; no river-specific winter fly/CFS logs retrieved.",
    "region": "Northern Oregon",
    "coordinates": "-123.835827,45.352812,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Nestucca River",
    "description": "Classic pool-and-run swung-fly water; large hatchery + wild-broodstock program. Late-Nov 2026 flows ~690-840 cfs.",
    "region": "Northern Oregon",
    "coordinates": "-123.847061,45.266494,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Nestucca River (near Beaver / USGS 14303600)"
  },
  {
    "name": "Calawah River",
    "description": "Technical freestone tributary joining Bogachiel below hatchery; clears 12-24h faster than Hoh.",
    "region": "WA / OP",
    "coordinates": "-124.392987,47.960077,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Bogachiel River",
    "description": "1,200-2,000 cfs ideal drift (lower for wading); 27-28 ft. Clears 12-24h faster than Hoh.",
    "region": "WA / OP",
    "coordinates": "-124.357089,47.894419,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Hoh River",
    "description": "1,500-4,000 cfs fishable; under 2,500 cfs emerald-green spey ideal; under 800-1,000 cfs gin-clear. Verify WDFW Dec 1 reopening.",
    "region": "WA / OP",
    "coordinates": "-124.249722,47.806944,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Hoh River (at US Hwy 101 / USGS 12041200)"
  },
  {
    "name": "Satsop River",
    "description": "Drift boat essential due to private land; check WDFW Jan/Mar fork closures.",
    "region": "WA / OP",
    "coordinates": "-123.494884,47.000651,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Smith River",
    "description": "CDFW low-flow floor: 600 cfs. Fishable dropping below 10 ft; low/stealth below 8 ft. Gear/side-drifting dominant in retrieved logs.",
    "region": "NorCal",
    "coordinates": "-124.0762,41.7915,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Eel River Main",
    "description": "CDFW low-flow floor: 350 cfs. Greening below 5,000-6,000 cfs; 1,000-1,650 cfs fishable.",
    "region": "NorCal",
    "coordinates": "-124.099741,40.491494,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Van Duzen River",
    "description": "CDFW low-flow floor: 150 cfs. Slow to clear (~10 dry days after storm peaks); ~980 cfs dropping.",
    "region": "NorCal",
    "coordinates": "-123.890846,40.480385,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Mattole River",
    "description": "CDFW low-flow floor: 320 cfs.",
    "region": "NorCal",
    "coordinates": "-124.283354,40.313161,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "South Fork Eel River",
    "description": "CDFW low-flow floor: 340 cfs. 1,000-1,500 cfs green.",
    "region": "NorCal",
    "coordinates": "-123.776116,40.181779,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Navarro River",
    "description": "CDFW low-flow floor: 200 cfs.",
    "region": "NorCal",
    "coordinates": "-123.668056,39.170278,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Garcia River",
    "description": "Mendocino County coastal steelhead stream.",
    "region": "NorCal",
    "coordinates": "-123.733631,38.954353,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Gualala River",
    "description": "CDFW low-flow floor: 150 cfs.",
    "region": "NorCal",
    "coordinates": "-123.426639,38.709029,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Coos / Millicoma",
    "description": "Private timberlands restrict public access; no winter fly/spey logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.056,43.476,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Coquille River - North Fork (near Myrtle Point)",
    "description": "December winter steelhead opener; no winter fly/spey logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.107778,43.068056,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Coquille River - Main",
    "description": "December winter steelhead opener; slow early 2026 start reported.",
    "region": "Southern Oregon",
    "coordinates": "-124.147048,43.065665,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "New River (Floras/New River Pair)",
    "description": "Coastal stream paired with Floras Creek; no winter spey CFS logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.458446,43.000664,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Floras Creek (Hwy 101 south of Langlois)",
    "description": "South Coast registry entry; no winter spey CFS logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.452081,42.916036,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Coquille River - South Fork",
    "description": "December winter steelhead opener; no winter fly/spey logs retrieved.",
    "region": "Southern Oregon",
    "coordinates": "-124.0707,42.8915,0",
    "details": null,
    "evidenceClass": "gap",
    "evidence": "No info found"
  },
  {
    "name": "Sixes River",
    "description": "Also serves as Elk River basin index. Spey swinging noted; closes Mar 31.",
    "region": "Southern Oregon",
    "coordinates": "-124.4825,42.816944,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Elk River",
    "description": "No USGS gauge; call hotline (541) 332-0405. Fly sweet spot 3-5 ft (~5 ft and dropping ideal). Clears 1-2 days post-storm; Feb-Mar wild peak.",
    "region": "Southern Oregon",
    "coordinates": "-124.4028,42.7389,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Elk River (Elk River Hatchery)"
  },
  {
    "name": "Rogue River - near McLeod",
    "description": "Upper Rogue near Cole M. Rivers Hatchery; dam releases often stay clear during lower-basin blowouts. Late peak Feb-Apr.",
    "region": "Southern Oregon",
    "coordinates": "-122.715041,42.655404,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Rogue River",
    "description": "Lower Rogue (RM 5-37). Earliest winter fish Dec-Jan; 13 ft 8-wt spey, T8/T11 tips, inside edges. Clarity tied to Illinois River.",
    "region": "Southern Oregon",
    "coordinates": "-124.062,42.592778,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Rogue River (Agness / USGS 14372300)"
  },
  {
    "name": "Rogue River - Dodge Bridge near Eagle Point",
    "description": "~2,500 cfs ideal for shorter winter spey floats (T11/T14 + Intruders); artificial flies/lures only Shady Cove to Dodge Bridge through Dec 31.",
    "region": "Southern Oregon",
    "coordinates": "-122.842820,42.524847,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Rogue River - Raygold near Central Point",
    "description": "Upper-middle Rogue gauge; late-winter fish build Feb-Apr.",
    "region": "Southern Oregon",
    "coordinates": "-122.99,42.44,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Rogue River - Grants Pass",
    "description": "Middle Rogue winter steelhead (Jan-Mar). Prime 3,000-4,000 cfs; swing/wade 1,500-3,000 cfs; low ~1,200 cfs.",
    "region": "Southern Oregon",
    "coordinates": "-123.317836,42.430396,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Rogue River - Grants Pass (Variant / USGS 14361500)"
  },
  {
    "name": "Pistol River (Pistol River Loop Rd)",
    "description": "Southwest Zone coastal winter steelhead stream; limited bank access.",
    "region": "Southern Oregon",
    "coordinates": "-124.39555,42.27222,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco - Nook Bar",
    "description": "Upper Chetco access bar; drought-year indicator-fly boundary extends from RM 2.2 to Nook Creek.",
    "region": "Southern Oregon",
    "coordinates": "-124.157917,42.145817,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco - Miller Bar",
    "description": "Upper Chetco holding water and boat launch.",
    "region": "Southern Oregon",
    "coordinates": "-124.178583,42.139333,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco River",
    "description": "Fishable below 4,000 cfs; ideal below 3,000 cfs. Mid-Dec to Mar 31 (peak mid-Jan to Feb). Rogue-South Coast validation required.",
    "region": "Southern Oregon",
    "coordinates": "-124.187311,42.123443,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Chetco River (near Brookings / USGS 14400000)"
  },
  {
    "name": "Chetco - Alfred A. Loeb State Park",
    "description": "Classic Chetco steelhead drift and bank access above North Fork.",
    "region": "Southern Oregon",
    "coordinates": "-124.187967,42.112467,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Chetco - Social Security Bar Boat Launch",
    "description": "Key lower Chetco steelhead bar and drift takeout.",
    "region": "Southern Oregon",
    "coordinates": "-124.226999,42.064643,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Winchuck River (Winchuck Valley Ref)",
    "description": "Modest wild winter steelhead below Wheeler Creek; limited bank access.",
    "region": "Southern Oregon",
    "coordinates": "-124.153911,42.028726,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Klamath River",
    "description": "2,630 cfs clear / 5,100 cfs rising (Nov 2026); 1,320 cfs wadeable swing reference.",
    "region": "Southern Oregon",
    "coordinates": "-123.5345,41.3034,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Trinity River",
    "description": "Lower Trinity gauge station.",
    "region": "Southern Oregon",
    "coordinates": "-123.673628,41.049824,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Trinity River",
    "description": "~300 cfs low/clear post-pulse winter fly conditions (Feb 2026); check TRRP releases.",
    "region": "Southern Oregon",
    "coordinates": "-122.801111,40.724722,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Siletz River",
    "description": "Town loop float and beyond; 7-8 wt switch/spey. Guide tables: 4-6.5 ft. First confirmed Nov 15-16, 2026 winter fish.",
    "region": "Central Oregon",
    "coordinates": "-123.8873,44.7151,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Siletz River (at Siletz / USGS 14305500)"
  },
  {
    "name": "Alsea River",
    "description": "Pool-and-run structure ideal for swung flies. Guide tables: 3.5-6.5 ft at Tidewater. Early hatchery Nov-Apr.",
    "region": "Central Oregon",
    "coordinates": "-123.831778,44.385954,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Alsea River (Tidewater / USGS 14306500)"
  },
  {
    "name": "Siuslaw River",
    "description": "Guide tables: 4-7 ft at Mapleton. Winter steelhead Jan through mid-Apr wild broodstock.",
    "region": "Central Oregon",
    "coordinates": "-123.883166,44.062343,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Umpqua River Main",
    "description": "Big-water February fishery (Elkton to Sawyers Rapids and Bunch Bar). Guide tables: 4-8 ft (~6 ft optimal).",
    "region": "Central Oregon",
    "coordinates": "-123.555373,43.585944,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "North Umpqua River",
    "description": "Closed to steelhead through Nov 30, 2026 (verify Dec 1 status). Steamboat + NF Copeland ~2,000 cfs heuristic; swung sculpins/streamers.",
    "region": "Central Oregon",
    "coordinates": "-123.411544,43.270967,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "North Umpqua River (Winchester / USGS 14319500)"
  },
  {
    "name": "Necanicum River",
    "description": "Early hatchery run mid-Nov to early Feb; wild run mid-Jan to Mar.",
    "region": "Northern Oregon",
    "coordinates": "-123.922414,46.001583,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Nehalem River",
    "description": "Wild-only mainstem; clears slowest on North Coast. Upper river CLOSED to all angling (late Nov 2026); fish below Elsie bridge.",
    "region": "Northern Oregon",
    "coordinates": "-123.755405,45.703999,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "North Fork Nehalem",
    "description": "Earliest North Coast hatchery winter steelhead (late Nov-Jan) plus later wild broodstock; new Weyerhaeuser permit access below hatchery.",
    "region": "Northern Oregon",
    "coordinates": "-123.7745,45.6614,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Wilson River",
    "description": "Hwy 6 bank access; wild-broodstock hatchery run peaks with Feb-Mar wild fish. Flashy hydrograph.",
    "region": "Northern Oregon",
    "coordinates": "-123.725121,45.475940,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Trask River",
    "description": "Tillamook basin overflow option; verify closures above Milepost 7.",
    "region": "Northern Oregon",
    "coordinates": "-123.710397,45.446218,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Tillamook River (Variant / Yellow Fir Rd)",
    "description": "Tillamook Bay tributary; no river-specific winter fly/CFS logs retrieved.",
    "region": "Northern Oregon",
    "coordinates": "-123.835827,45.352812,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Nestucca River",
    "description": "Classic pool-and-run swung-fly water; large hatchery + wild-broodstock program. Late-Nov 2026 flows ~690-840 cfs.",
    "region": "Northern Oregon",
    "coordinates": "-123.847061,45.266494,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Nestucca River (near Beaver / USGS 14303600)"
  },
  {
    "name": "Calawah River",
    "description": "Technical freestone tributary joining Bogachiel below hatchery; clears 12-24h faster than Hoh.",
    "region": "WA / OP",
    "coordinates": "-124.392987,47.960077,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Bogachiel River",
    "description": "1,200-2,000 cfs ideal drift (lower for wading); 27-28 ft. Clears 12-24h faster than Hoh.",
    "region": "WA / OP",
    "coordinates": "-124.357089,47.894419,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  },
  {
    "name": "Hoh River",
    "description": "1,500-4,000 cfs fishable; under 2,500 cfs emerald-green spey ideal; under 800-1,000 cfs gin-clear. Verify WDFW Dec 1 reopening.",
    "region": "WA / OP",
    "coordinates": "-124.249722,47.806944,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info",
    "profileKey": "Hoh River (at US Hwy 101 / USGS 12041200)"
  },
  {
    "name": "Satsop River",
    "description": "Drift boat essential due to private land; check WDFW Jan/Mar fork closures.",
    "region": "WA / OP",
    "coordinates": "-123.494884,47.000651,0",
    "details": null,
    "evidenceClass": "limited",
    "evidence": "Limited / mixed info"
  }
]

ENRICHED = {
  "Rogue River (Agness / USGS 14372300)": {
    "season": "December–January earliest; lower-river winter fish",
    "evidence": "Strong — documented spey tactics",
    "evidenceClass": "strong",
    "flow": "No information found.",
    "flowType": "Tactical notes; no flow number",
    "approach": "Target shallow inside edges, travel lanes, tailouts and softer lies. Swing all the way to your feet; near tidewater, account for tidal movement.",
    "gear": "13 ft 8 wt spey; T8–T11 tips; 30–35 lb leader reported by guides",
    "access": "Agness, Lobster Creek, Quosatana Creek and lower-river gravel bars. Gauge/clarity context also depends on the Illinois River.",
    "caveat": "Agness flow averages and storm peaks are contextual hydrology, not a swing-fishing threshold."
  },
  "Rogue River - Grants Pass (Variant / USGS 14361500)": {
    "season": "January–March peak",
    "evidence": "Strong — swing/wade reports",
    "evidenceClass": "strong",
    "flow": "1,500–3,000 cfs swing/wade; 3,000–4,000 cfs described as prime winter water",
    "flowType": "Guide-reported swing and fishable ranges",
    "approach": "Low/clear water near 1,200 cfs calls for deeper slots, lighter tackle and dawn/dusk timing.",
    "gear": "Intruders, Prom Dress, leeches and Possie Bugger; sink-tip choice and presentation depend on water.",
    "access": "Chinook, Matson, Griffin and Schroeder parks; Robertson Bridge to Hog Creek; Gold Hill.",
    "caveat": "These are guide benchmarks, not universal safe-wading limits."
  },
  "Chetco River (near Brookings / USGS 14400000)": {
    "season": "Mid-December–March 31; peak mid-January–February",
    "evidence": "Moderate — spey swinging confirmed, limited fly-specific logs",
    "evidenceClass": "moderate",
    "flow": "Below 4,000 cfs generally described as fishable; below 3,000 cfs often cited as preferable",
    "flowType": "General fishable range; not swing-only",
    "approach": "Apply published ranges selectively to swingable tailouts and inside seams; many published reports are for drift/gear anglers.",
    "gear": "Spey swinging reported on the Chetco; no reliable river-specific fly setup range established in the research.",
    "access": "Loeb State Park, Social Security Bar, Miller Bar, Nook Bar and Second Bridge / Ice Box.",
    "caveat": "Flashy, undammed river; can rise rapidly. Drought-year special gear restrictions may apply."
  },
  "Elk River (Elk River Hatchery)": {
    "season": "Late November/December–March; wild fish peak February–March",
    "evidence": "Some — fly-specific staff-gauge reports",
    "evidenceClass": "moderate",
    "flow": "3–5 ft on Elk River Hatchery staff gauge; around 5 ft and dropping described as classic",
    "flowType": "Fly-fishing range on hatchery staff gauge",
    "approach": "A fast-clearing South Coast option; sources report clearing in 1–2 days after storms. Below about 3 ft, use stealth, long leaders and small flies.",
    "gear": "No robust source-specific spey setup established.",
    "access": "Hatchery-to-Iron Head reach; mouth to Bald Mountain Creek is described as open steelhead reach.",
    "caveat": "No active USGS gauge identified in the research. Call hatchery staff-gauge hotline and confirm current rules."
  },
  "Alsea River (Tidewater / USGS 14306500)": {
    "season": "Early hatchery fish from mid-November; wild-broodstock fish extend into March/April",
    "evidence": "Strong — river described as ideal for swung flies",
    "evidenceClass": "strong",
    "flow": "3.5–6.5 ft at Tidewater gauge",
    "flowType": "Guide-reported gauge height",
    "approach": "Pool-and-run structure; research describes light crowds and water well suited to swinging flies.",
    "gear": "7–8 wt switch/spey is a reasonable regional baseline, not a verified Alsea-specific requirement.",
    "access": "Tidewater reach; verify individual bank access and current conditions.",
    "caveat": "Gauge height is not interchangeable with CFS; use the named Tidewater gauge."
  },
  "Siletz River (at Siletz / USGS 14305500)": {
    "season": "Early hatchery and wild-broodstock arrivals; first reported 2026–27 fish November 15–16",
    "evidence": "Strong — explicit switch/spey water description",
    "evidenceClass": "strong",
    "flow": "4–6.5 ft at Siletz gauge",
    "flowType": "Guide-reported gauge height",
    "approach": "Town-loop reach and beyond; long runs, deeper pools, tailouts and soft inside seams.",
    "gear": "7–8 wt switch or spey rods reported for larger-profile flies.",
    "access": "Town loop float and nearby reaches; check current road advisories and legal access.",
    "caveat": "The late-November 2026 storm rise is an observation, not a target threshold."
  },
  "Nestucca River (near Beaver / USGS 14303600)": {
    "season": "Winter hatchery and wild-broodstock fishery",
    "evidence": "Strong — pool-and-run water described as ideal for swung flies",
    "evidenceClass": "strong",
    "flow": "No information found.",
    "flowType": "Recent gauge observations only; not a target range",
    "approach": "Classic pool-and-run structure; long lower-river drift and Highway 22/101 corridor access are described in the research.",
    "gear": "Spey-casting clinics reported on the river; no definitive river-specific rod/tip prescription established.",
    "access": "Lower river and Highway 22/101 corridor toward Blaine and Three Rivers; verify bank access.",
    "caveat": "Do not treat the late-November 690–840 cfs observations as a recommended fishing window."
  },
  "Hoh River (at US Hwy 101 / USGS 12041200)": {
    "season": "Hatchery fish from mid-December; wild fish peak February–March",
    "evidence": "Strong — detailed spey reports",
    "evidenceClass": "strong",
    "flow": "1,500–4,000 cfs described as fishable; below 2,500 cfs cited as emerald-green spey sweet spot",
    "flowType": "Guide-reported fishable and swing range",
    "approach": "Upper Hoh during higher water; lower Hoh as flows fall. Below 800–1,000 cfs, research describes very clear, demanding conditions.",
    "gear": "12–14 ft 7–8 wt spey; Skagit; T8–T14; flies include Hoh Bo Spey, Dirty Hoh and Intruders.",
    "access": "Upper/lower Hoh divided by Highway 101; the mapped point is the USGS gauge, not a specific fishing access point.",
    "caveat": "The research reported a temporary closure and anticipated reopening; verify current WDFW emergency rules."
  },
  "Sol Duc River (research entry; no coordinate in current KMZ)": {
    "season": "Winter wild steelhead; Quillayute system",
    "evidence": "Strong — described as premier Olympic Peninsula swing river",
    "evidenceClass": "strong",
    "flow": "8–12 staff-gauge boards described as ideal; up to 15 boards fishable. Research gives approximate 2,100–3,000 cfs equivalent.",
    "flowType": "Washington Ecology staff-gauge boards; approximate CFS equivalence",
    "approach": "Technical pocket water, heavy riffles and tailouts; freestone tributary clears faster than the Hoh.",
    "gear": "Skagit heads, T11/T14 tips; Intruders, Prom Dress, Hobo Spey, Dirty Hoh and Sol Duc Spey.",
    "access": "Joins the Bogachiel at Three Rivers; no verified point coordinate included in the supplied coordinate set.",
    "caveat": "No Sol Duc placemark in the current KMZ because the coordinate notes did not contain a verified location."
  },
  "North Umpqua River (Winchester / USGS 14319500)": {
    "season": "Winter steelhead season; check seasonal opening",
    "evidence": "Moderate — swung streamers documented; fly-only reach",
    "evidenceClass": "moderate",
    "flow": "Steamboat Creek + North Fork at Copeland Creek around 2,000 cfs is a reported heuristic; Winchester gauge reading is not directly interchangeable.",
    "flowType": "Multi-gauge heuristic, not a Winchester threshold",
    "approach": "Swinging streamers such as articulated sculpins is reported, alongside deep nymphing.",
    "gear": "Streamers/sculpins; no specific spey setup established in this research.",
    "access": "Below Soda Springs Dam toward River Forks Park; upper Fly Water has separate regulations.",
    "caveat": "Research states closure through November 30, 2026 with no confirmed December 1 reopening at the time. Verify ODFW rules."
  }
}

REGIONS = ["NorCal", "Southern Oregon", "Central Oregon", "Northern Oregon", "WA / OP"]
COLORS = {
    "strong": [47, 139, 104, 230],
    "moderate": [205, 153, 72, 230],
    "limited": [91, 145, 173, 225],
    "gap": [135, 145, 142, 190],
}

def _coordinates(record):
    try:
        lon, lat, *_ = [float(value) for value in record["coordinates"].split(",")]
        if -180 <= lon <= 180 and -90 <= lat <= 90:
            return lon, lat
    except (KeyError, TypeError, ValueError):
        pass
    return None

def _profile(record):
    return ENRICHED.get(record.get("profileKey") or record["name"]) or {
        "season": "No information found.",
        "evidence": record.get("evidence", "Limited / mixed info"),
        "evidenceClass": record.get("evidenceClass", "gap"),
        "flow": "No information found.",
        "flowType": "",
        "approach": record.get("description", "No information found."),
        "gear": "No information found.",
        "access": "Unknown access.",
        "caveat": "",
    }

def render_rivers():
    st.title("River Info")
    st.caption("Winter steelhead river locations, access notes, swing-fishing information, and field position.")

    # GPS is requested only when the user presses the component's location button.
    gps = streamlit_geolocation() if streamlit_geolocation else None
    gps_point = None
    if isinstance(gps, dict) and gps.get("latitude") is not None and gps.get("longitude") is not None:
        try:
            gps_point = {
                "lat": float(gps["latitude"]),
                "lon": float(gps["longitude"]),
                "accuracy": gps.get("accuracy"),
            }
            accuracy = gps_point["accuracy"]
            accuracy_text = f" · ±{accuracy:.0f} m accuracy" if isinstance(accuracy, (int, float)) else ""
            st.caption(f"Current position: {gps_point['lat']:.6f}, {gps_point['lon']:.6f}{accuracy_text}")
        except (TypeError, ValueError):
            gps_point = None
    elif streamlit_geolocation is None:
        st.info("GPS component is not installed in this build.")

    search = st.text_input("Find a river, reach, access point, or note", key="river_info_search")
    selected_regions = st.multiselect("Regions", REGIONS, default=REGIONS, key="river_info_regions")
    query = search.casefold().strip()

    filtered = []
    for idx, record in enumerate(DATA):
        if record.get("region") not in selected_regions:
            continue
        haystack = " ".join([
            record.get("name", ""),
            record.get("description", ""),
            record.get("region", ""),
            record.get("evidence", ""),
        ]).casefold()
        if query and query not in haystack:
            continue
        coords = _coordinates(record)
        if coords:
            filtered.append((idx, record, coords))

    st.caption(f"{len(filtered)} mapped locations · {len(DATA)} total registry entries")
    if not filtered:
        st.warning("No locations match the current search and region filters.")
        return

    options = [item[0] for item in filtered]
    selected_idx = st.selectbox(
        "Selected river / location",
        options,
        format_func=lambda idx: DATA[idx]["name"],
        key="river_info_selected",
    )
    selected_record = DATA[selected_idx]
    selected_coords = _coordinates(selected_record)

    map_rows = []
    for idx, record, (lon, lat) in filtered:
        map_rows.append({
            "name": record["name"],
            "description": record.get("description", ""),
            "lon": lon,
            "lat": lat,
            "color": [243, 166, 76, 255] if idx == selected_idx else COLORS.get(record.get("evidenceClass"), COLORS["gap"]),
            "radius": 1150 if idx == selected_idx else 750,
        })

    layers = [
        pdk.Layer(
            "ScatterplotLayer",
            data=pd.DataFrame(map_rows),
            get_position=["lon", "lat"],
            get_color="color",
            get_radius="radius",
            radius_min_pixels=5,
            radius_max_pixels=17,
            pickable=True,
            stroked=True,
            filled=True,
            get_line_color=[28, 42, 42, 230],
            line_width_min_pixels=1,
        )
    ]

    if gps_point:
        gps_df = pd.DataFrame([{
            "lon": gps_point["lon"],
            "lat": gps_point["lat"],
            "color": [220, 65, 55, 255],
            "radius": 900,
        }])
        layers.append(pdk.Layer(
            "ScatterplotLayer",
            data=gps_df,
            get_position=["lon", "lat"],
            get_color="color",
            get_radius="radius",
            radius_min_pixels=8,
            radius_max_pixels=20,
            pickable=False,
            stroked=True,
            filled=True,
            get_line_color=[255, 255, 255, 255],
            line_width_min_pixels=2,
        ))

    if gps_point:
        center_lat, center_lon, zoom = gps_point["lat"], gps_point["lon"], 7
    else:
        center_lon, center_lat = selected_coords
        zoom = 8

    view_state = pdk.ViewState(
        latitude=center_lat,
        longitude=center_lon,
        zoom=zoom,
        pitch=0,
        bearing=0,
    )
    st.pydeck_chart(
        pdk.Deck(
            layers=layers,
            initial_view_state=view_state,
            map_style=pdk.map_styles.CARTO_LIGHT,
            tooltip={
                "html": "<b>{name}</b><br/>{description}",
                "style": {"backgroundColor": "#172526", "color": "white"},
            },
        ),
        use_container_width=True,
        height=520,
    )
    st.caption("Green = stronger fly/spey evidence · Gold = moderate · Blue = limited · Gray = research gap · Orange = selected · Red = your GPS position")

    profile = _profile(selected_record)
    st.subheader(selected_record["name"])
    st.caption(f'{selected_record.get("region", "Region not specified")} · {profile.get("evidence", selected_record.get("evidence", ""))}')
    st.markdown(f"**Season**  \n{profile.get('season', 'No information found.')}")
    st.markdown(f"**Flow information**  \n{profile.get('flow', 'No information found.')}")
    if profile.get("flowType"):
        st.caption(profile["flowType"])
    st.markdown(f"**Approach / water**  \n{profile.get('approach', 'No information found.')}")
    st.markdown(f"**Gear**  \n{profile.get('gear', 'No information found.')}")
    st.markdown(f"**Access**  \n{profile.get('access', 'Unknown access.')}")
    if profile.get("caveat"):
        st.warning(profile["caveat"])
    st.caption(f"Map point: {selected_coords[1]:.6f}, {selected_coords[0]:.6f} · Coordinates identify the registry location, not necessarily a legal access point.")
