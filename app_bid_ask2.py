import os
import json
import asyncio
from datetime import datetime, timedelta
from collections import defaultdict
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pymongo import MongoClient, DESCENDING
from redis.asyncio import Redis
import logging
import time

# Setup logging with detailed format
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s'
)
logger = logging.getLogger(__name__)

# Static folder
os.makedirs("static", exist_ok=True)

# Mongo and Redis config
MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "fno_stockbid47"
REDIS_URI = "redis://localhost:6379/0"

# --- Sector Configuration ---
SECTOR_MAPPING = {
    "Banking": [
        "KOTAKBANK", "INDIANB", "UNIONBANK", "ICICIBANK", "BANKBARODA", 
        "IDFCFIRSTB", "PNB", "YESBANK", "BANKINDIA", "BANDHANBNK", 
        "HDFCBANK", "AXISBANK", "RBLBANK", "INDUSINDBK", "FEDERALBNK", 
        "AUBANK", "CANBK", "SBIN"
    ],
    "Agriculture": [
        "PATANJALI", "TATACONSUM"
    ],
    "Alcohol": [
        "UNITDSPR"
    ],
    "Auto & Ancillaries": [
        "UNOMINDA", "BAJAJ-AUTO", "BOSCHLTD", "TIINDIA", "MOTHERSON", 
        "M&M", "TVSMOTOR", "ASHOKLEY", "HEROMOTOCO", "EXIDEIND", 
        "MARUTI", "EICHERMOT", "SONACOMS", "CUMMINSIND"
    ],
    "Aviation": [
        "HAL", "INDIGO", "BDL", "BEL"
    ],
    "Capital Goods": [
        "INOXWIND", "SUZLON", "SIEMENS", "CGPOWER", "ABB", "HAVELLS", 
        "BHEL", "POWERINDIA"
    ],
    "Chemicals": [
        "UPL", "ASIANPAINTS", "PIIND", "SOLARINDS", "PIDILITIND"
    ],
    "Construction Materials": [
        "DALBHARAT", "AMBUJACEM", "ULTRACEMO", "SHREECEM"
    ],
    "Consumer Durables": [
        "AMBER", "CROMPTON", "PGEL", "VOLTAS", "DIXON", "BLUESTARCO"
    ],
    "Jewelry & Diamond": [
        "KALYANKJIL", "TITAN"
    ],
    "Electrical": [
        "KAYNES", "POLYCAB", "KEI"
    ],
    "Finance": [
        "IIFL", "HUCO", "LICHSGFIN", "ABCAPITAL", "KFITECH", "MANAPPURAM", 
        "RECLTD", "SBICARD", "LTF", "IRFC", "CHOLAFIN", "PFC", "BSE", 
        "HDFCAMC", "CDSL", "ANGELONE", "BAJAJFINSV", "360ONE", "SHRIRAMFIN", 
        "JIOFIN", "SAMMAANCAP", "BAJFINANCE", "MUTHOOTFIN", "NUVAMA", "MCX", 
        "MFSL", "PNBHOUSING", "CAMS"
    ],
    "FMCG": [
        "DABUR", "HINDUNILVR", "BRITANNIA", "MARICO", "JUBLFOOD", 
        "NESTLEIND", "COLPAL", "VBL", "GODREJCP"
    ],
    "Healthcare": [
        "DRREDDY", "ZYDUSLIFE", "BIOCON", "CIPLA", "DIVISLAB", "SYNGENE", 
        "LUPIN", "MANKIND", "APOLLOHOSP", "AUROPHARMA", "GLENMARK", 
        "MAXHEALTH", "TORNTPHARM", "FORTIS", "ALKEM", "SUNPHARMA", 
        "LAURUSLABS", "PPLPHARMA"
    ],
    "Hospitality": [
        "INDHOTEL"
    ],
    "Industrial Gas & Fuels": [
        "GAIL", "IGL"
    ],
    "Infrastructure": [
        "RVNL", "NCC", "GMRAIRPORT", "ADANIPORTS", "LT"
    ],
    "Insurance": [
        "LICI", "ICICIGI", "ICICIPRULI", "HDFCLIFE", "SBILIFE", "POLICYBZR"
    ],
    "Logistics": [
        "CONCOR", "DELHIVERY"
    ],
    "Manufacturing": [
        "TITAGARH"
    ],
    "Metals & Mining": [
        "COALINDIA", "NATIONALUM", "SAIL", "JINDALSTEL", "NMDC", 
        "HINDALCO", "HINDZINC", "TATASTEEL", "BHARATFORG", "VEDL", 
        "JSWSTEEL", "APLAPOLLO"
    ],
    "Oil & Gas": [
        "OIL", "ONGC", "PETRONET", "IOC", "HINDPETRO", "RELIANCE", "BPCL"
    ],
    "Plastics Products": [
        "SUPREMEIND", "ASTRAL"
    ],
    "Power": [
        "IEX", "POWERGRID", "IREDA", "NTPC", "NHPC", "JSWENERGY", 
        "TORNTPOWER", "TATAPOWER", "ADANIENSOL"
    ],
    "Real Estate": [
        "NBCC", "PHOENIXLTD", "LODHA", "DLF", "PRESTIGE", "OBEROIRLTY", 
        "GODREJPROP"
    ],
    "Retail": [
        "TRENT", "DMART"
    ],
    "Ship Building": [
        "MAZDOCK"
    ],
    "Software & IT": [
        "MPHASIS", "TECHM", "WIPRO", "OFSS", "TATAELXSI", "CYIENT", 
        "KPITTECH", "ETERNAL", "INFY", "TCS", "IRCTC", "COFORGE", 
        "LTIM", "NYKAA", "PAYTM", "PERSISTENT", "HCLTECH"
    ],
    "Telecom": [
        "INDUSTOWER", "IDEA", "HFCL", "BHARTIARTL"
    ],
    "Textiles": [
        "PAGEIND"
    ],
    "Trading": [
        "ADANIENT"
    ],
    "Miscellaneous": [
        "NAUKRI", "ADANIGREEN"
    ],
    "Diversified": [
        "TATATECH", "GRASIM", "ITC", "SRF"
    ]
}

# Complete mapping for MongoDB collection names to stock symbols
COMPANY_TO_SYMBOL = {
    # Banking
    "KOTAK MAHINDRA BANK LTD": "KOTAKBANK",
    "INDIAN BANK": "INDIANB", 
    "UNION BANK OF INDIA": "UNIONBANK",
    "ICICI BANK LIMITED": "ICICIBANK",
    "BANK OF BARODA": "BANKBARODA",
    "IDFC FIRST BANK LIMITED": "IDFCFIRSTB",
    "PUNJAB NATIONAL BANK": "PNB",
    "YES BANK LIMITED": "YESBANK",
    "BANK OF INDIA": "BANKINDIA",
    "BANDHAN BANK LIMITED": "BANDHANBNK",
    "HDFC BANK LIMITED": "HDFCBANK",
    "AXIS BANK LIMITED": "AXISBANK",
    "RBL BANK LIMITED": "RBLBANK",
    "INDUSIND BANK LIMITED": "INDUSINDBK",
    "FEDERAL BANK LTD": "FEDERALBNK",
    "AU SMALL FINANCE BANK LTD": "AUBANK",
    "CANARA BANK": "CANBK",
    "STATE BANK OF INDIA": "SBIN",
    
    # Auto & Ancillaries
    "UNO Minda Limited": "UNOMINDA",
    "BAJAJ AUTO LIMITED": "BAJAJ-AUTO",
    "BOSCH LIMITED": "BOSCHLTD",
    "TUBE INVESTMENTS OF INDIA LTD": "TIINDIA",
    "SAMVARDHANA MOTHERSON INT LTD": "MOTHERSON",
    "MAHINDRA & MAHINDRA LIMITED": "M&M",
    "TVS MOTOR COMPANY LIMITED": "TVSMOTOR",
    "ASHOK LEYLAND LTD": "ASHOKLEY",
    "HERO MOTOCORP LIMITED": "HEROMOTOCO",
    "EXIDE INDUSTRIES LTD": "EXIDEIND",
    "MARUTI SUZUKI INDIA LTD": "MARUTI",
    "EICHER MOTORS LTD": "EICHERMOT",
    "SONA BLW PRECISION FORGINGS": "SONACOMS",
    "CUMMINS INDIA LTD": "CUMMINSIND",
    
    # Aviation
    "HINDUSTAN AERONAUTICS LIMITED": "HAL",
    "INTERGLOBE AVIATION LIMITED": "INDIGO",
    "BDL LIMITED": "BDL",
    "BHARAT ELECTRONICS LTD": "BEL",
    
    # Capital Goods
    "INOX WIND LIMITED": "INOXWIND",
    "SUZLON ENERGY LIMITED": "SUZLON",
    "SIEMENS LTD": "SIEMENS",
    "CG POWER AND IND SOLUTIONS LTD": "CGPOWER",
    "ABB INDIA LIMITED": "ABB",
    "HAVELLS INDIA LIMITED": "HAVELLS",
    "BHARAT HEAVY ELECTRICALS LTD": "BHEL",
    "POWER INDIA LIMITED": "POWERINDIA",
    
    # Chemicals
    "UPL LIMITED": "UPL",
    "ASIAN PAINTS INDIA LTD": "ASIANPAINTS",
    "P I INDUSTRIES LTD": "PIIND",
    "SOLAR INDUSTRIES INDIA LIMITED": "SOLARINDS",
    "PIDILITE INDUSTRIES LTD": "PIDILITIND",
    
    # Construction Materials
    "DALMIA BHARAT LIMITED": "DALBHARAT",
    "AMBUJA CEMENTS LTD": "AMBUJACEM",
    "ULTRATECH CEMENT LIMITED": "ULTRACEMO",
    "SHREE CEMENTS LTD": "SHREECEM",
    
    # Consumer Durables
    "AMBER ENTERPRISES INDIA LTD": "AMBER",
    "CROMPTON GREAVES CONS ELEC LTD": "CROMPTON",
    "PG ELECTROPLAST LIMITED": "PGEL",
    "VOLTAS LTD": "VOLTAS",
    "DIXON TECHNOLOGIES INDIA LTD": "DIXON",
    "BLUE STAR LTD": "BLUESTARCO",
    
    # Jewelry & Diamond
    "KALYAN JEWELLERS INDIA LIMITED": "KALYANKJIL",
    "TITAN COMPANY LIMITED": "TITAN",
    
    # Electrical
    "KAYNES TECHNOLOGY INDIA LIMITED": "KAYNES",
    "POLYCAB INDIA LIMITED": "POLYCAB",
    "KEI INDUSTRIES LIMITED": "KEI",
    
    # Finance
    "IIFL FINANCE LIMITED": "IIFL",
    "HOUSING URBAN DEV CO LTD HUDCO": "HUCO",
    "LIC HOUSING FINANCE LIMITED": "LICHSGFIN",
    "ADITYA BIRLA CAPITAL LIMITED": "ABCAPITAL",
    "KFIN TECHNOLOGIES LIMITED": "KFITECH",
    "MANAPPURAM FINANCE LIMITED": "MANAPPURAM",
    "REC LIMITED": "RECLTD",
    "SBI CARDS AND PAYMENT SERV LTD": "SBICARD",
    "L&T FINANCE HOLDINGS LIMITED": "LTF",
    "INDIAN RAILWAY FIN CORP LTD": "IRFC",
    "CHOLAMANDALAM INVESTMENT AND F": "CHOLAFIN",
    "POWER FINANCE CORPORATION LTD": "PFC",
    "BSE LIMITED": "BSE",
    "HDFC ASSET MANAGEMENT CO LTD": "HDFCAMC",
    "CENTRAL DEPOSITORY SER IND LTD": "CDSL",
    "ANGEL ONE LIMITED": "ANGELONE",
    "BAJAJ FINSERV LIMITED": "BAJAJFINSV",
    "360 ONE WAM LIMITED": "360ONE",
    "SHRIRAM FINANCE LIMITED": "SHRIRAMFIN",
    "JIO FINANCIAL SERVICES LIMITED": "JIOFIN",
    "SAMMAAN CAPITAL LIMITED": "SAMMAANCAP",
    "BAJAJ FINANCE LIMITED": "BAJFINANCE",
    "MUTHOOT FINANCE LIMITED": "MUTHOOTFIN",
    "NUVAMA WEALTH MANAGEMENT": "NUVAMA",
    "MULTI COMMODITY EXCHANGE": "MCX",
    "MAX FINANCIAL SERVICES LIMITED": "MFSL",
    "PNB HOUSING FINANCE LIMITED": "PNBHOUSING",
    "COMPUTER AGE MANAGEMENT SERV": "CAMS",
    
    # FMCG
    "DABUR INDIA LTD": "DABUR",
    "HINDUSTAN UNILEVER LIMITED": "HINDUNILVR",
    "BRITANNIA INDUSTRIES LTD": "BRITANNIA",
    "MARICO LIMITED": "MARICO",
    "JUBILANT FOODWORKS LIMITED": "JUBLFOOD",
    "NESTLE INDIA LIMITED": "NESTLEIND",
    "COLGATE-PALMOLIVE (INDIA) LTD": "COLPAL",
    "VARUN BEVERAGES LIMITED": "VBL",
    "GODREJ CONSUMER PRODUCTS LTD": "GODREJCP",
    
    # Healthcare
    "DR REDDYS LABORATORIES LTD": "DRREDDY",
    "ZYDUS LIFESCIENCES LIMITED": "ZYDUSLIFE",
    "BIOCON LIMITED": "BIOCON",
    "CIPLA LIMITED": "CIPLA",
    "DIVIS LABORATORIES LIMITED": "DIVISLAB",
    "SYNGENE INTERNATIONAL LTD": "SYNGENE",
    "LUPIN LIMITED": "LUPIN",
    "MANKIND PHARMA LIMITED": "MANKIND",
    "APOLLO HOSPITALS ENTERPRISES L": "APOLLOHOSP",
    "AUROBINDO PHARMA LTD": "AUROPHARMA",
    "GLENMARK PHARMACEUTICALS LTD": "GLENMARK",
    "MAX HEALTHCARE INSTITUTE LTD": "MAXHEALTH",
    "TORRENT PHARMACEUTICALS LTD": "TORNTPHARM",
    "FORTIS HEALTHCARE LIMITED": "FORTIS",
    "ALKEM LABORATORIES LIMITED": "ALKEM",
    "SUN PHARMACEUTICAL INDUSTRIES": "SUNPHARMA",
    "LAURUS LABS LIMITED": "LAURUSLABS",
    "PIRAMAL PHARMA LIMITED": "PPLPHARMA",
    
    # Hospitality
    "INDIAN HOTELS CO LTD": "INDHOTEL",
    
    # Industrial Gas & Fuels
    "GAIL (INDIA) LIMITED": "GAIL",
    "INDIAN GAS LTD": "IGL",
    
    # Infrastructure
    "RAIL VIKAS NIGAM LIMITED": "RVNL",
    "NCC LIMITED": "NCC",
    "GMR AIRPORTS LIMITED": "GMRAIRPORT",
    "ADANI PORT AND SPECIAL ECONO": "ADANIPORTS",
    "LARSEN AND TOUBRO LIMITED": "LT",
    
    # Insurance
    "LIFE INSURANCE CORP OF IND LIC": "LICI",
    "ICICI LOMBARD GEN INSURANCE CO": "ICICIGI",
    "ICICI PRUDENTIAL LIFE INS CO": "ICICIPRULI",
    "HDFC LIFE INSURANCE COM LTD": "HDFCLIFE",
    "SBI LIFE INSURANCE COMPANY LTD": "SBILIFE",
    "PB FINTECH LTD POLICYBZR": "POLICYBZR",
    
    # Logistics
    "CONTAINER CORPORATION OF INDIA": "CONCOR",
    "DELHIVERY LIMITED": "DELHIVERY",
    
    # Manufacturing
    "TITAGARH RAIL SYSTEMS LIMITED": "TITAGARH",
    
    # Metals & Mining
    "COAL INDIA LIMITED": "COALINDIA",
    "NATIONAL ALUMINIUM CO LTD": "NATIONALUM",
    "STEEL AUTHORITY OF INDIA LTD": "SAIL",
    "JINDAL STEEL LIMITED": "JINDALSTEL",
    "NMDC LIMITED": "NMDC",
    "HINDALCO INDUSTRIES LIMITED": "HINDALCO",
    "HINDUSTAN ZINC LIMITED": "HINDZINC",
    "TATA STEEL LIMITED": "TATASTEEL",
    "BHARAT FORGE LIMITED": "BHARATFORG",
    "VEDANTA LIMITED": "VEDL",
    "JSW STEEL LIMITED": "JSWSTEEL",
    "APL APOLLO TUBES LIMITED": "APLAPOLLO",
    
    # Oil & Gas
    "OIL INDIA LIMITED": "OIL",
    "OIL AND NATURAL GAS CORPORATIO": "ONGC",
    "PETRONET LNG LIMITED": "PETRONET",
    "INDIAN OIL CORPORATION LIMITED": "IOC",
    "HINDUSTAN PETROLEUM CORP": "HINDPETRO",
    "RELIANCE INDUSTRIES": "RELIANCE",
    "BHARAT PETROLEUM CORPN LTD": "BPCL",
    
    # Plastics Products
    "SUPREME INDUSTRIES LTD": "SUPREMEIND",
    "ASTRAL LIMITED": "ASTRAL",
    
    # Power
    "INDIAN ENERGY EXCHANGE LTD": "IEX",
    "POWER GRID CORPORATION OF INDI": "POWERGRID",
    "INDIAN RENEWABLE ENERGY DEV AGENCY": "IREDA",
    "NTPC LIMITED": "NTPC",
    "NHPC LIMITED": "NHPC",
    "JSW ENERGY LIMITED": "JSWENERGY",
    "TORRENT POWER LIMITED": "TORNTPOWER",
    "TATA POWER CO LTD": "TATAPOWER",
    "ADANI ENERGY SOLUTIONS LIMITED": "ADANIENSOL",
    
    # Real Estate
    "NBCC LIMITED": "NBCC",
    "PHOENIX MILLS LIMITED": "PHOENIXLTD",
    "LODHA DEVELOPERS LIMITED": "LODHA",
    "DLF LIMITED": "DLF",
    "PRESTIGE ESTATES PROJECTS LIMI": "PRESTIGE",
    "OBEROI REALTY LIMITED": "OBEROIRLTY",
    "GODREJ PROPERTIES LIMITED": "GODREJPROP",
    
    # Retail
    "TRENT LTD": "TRENT",
    "AVENUE SUPERMARTS LTD DMART": "DMART",
    
    # Ship Building
    "MAZAGON DOCK SHIPBUILDERS LIMITED": "MAZDOCK",
    
    # Software & IT
    "MPHASIS LIMITED": "MPHASIS",
    "TECH MAHINDRA LIMITED": "TECHM",
    "WIPRO LIMITED": "WIPRO",
    "ORACLE FINANCIAL SERVICES SOFT": "OFSS",
    "TATA ELXSI LIMITED": "TATAELXSI",
    "CYIENT LIMITED": "CYIENT",
    "KPIT TECHNOLOGIES LIMITED": "KPITTECH",
    "ETERNAL LIMITED": "ETERNAL",
    "INFOSYS LTD": "INFY",
    "TATA CONSULTANCY SERVICES LTD": "TCS",
    "INDIAN RAIL CAT AND TOUR IRCTC": "IRCTC",
    "COFORGE LIMITED": "COFORGE",
    "LTIMINDTREE LIMITED": "LTIM",
    "NYKAA LIMITED": "NYKAA",
    "ONE 97 COMMUNICATIONS PAYTM": "PAYTM",
    "PERSISTENT SYSTEMS LIMITED": "PERSISTENT",
    "HCL TECHNOLOGIES LIMITED": "HCLTECH",
    
    # Telecom
    "INDUS TOWERS LIMITED": "INDUSTOWER",
    "VODAFONE IDEA LIMITED": "IDEA",
    "HFCL LIMITED": "HFCL",
    "BHARTI AIRTEL LTD": "BHARTIARTL",
    
    # Textiles
    "PAGE INDUSTRIES LTD": "PAGEIND",
    
    # Trading
    "ADANI ENTERPRISES LIMITED": "ADANIENT",
    
    # Miscellaneous
    "INFO EDGE (INDIA) LIMITED": "NAUKRI",
    "ADANI GREEN ENERGY LTD": "ADANIGREEN",
    
    # Diversified
    "TATA TECHNOLOGIES LIMITED": "TATATECH",
    "GRASIM INDUSTRIES LIMITED": "GRASIM",
    "ITC LIMITED": "ITC",
    "SRF LIMITED": "SRF",
    
    # Agriculture
    "PATANJALI FOODS LIMITED": "PATANJALI",
    "TATA CONSUMER PRODUCTS LIMITED": "TATACONSUM",
    
    # Alcohol
    "UNITED SPIRITS LIMITED": "UNITDSPR",
    
    # Missing mapping from your logs
    "TATA MOTORS PAX VEHICLES LTD": "TATAMOTORS",
    
    # Add WIPRO mapping to prevent errors
    "WIPRO LIMITED": "WIPRO",
    "WIPRO L": "WIPRO"
}

# --- High Performance Mongo Manager ---
class RealTimeMongoDBManager:
    def __init__(self):
        logger.info("🔄 INITIALIZING MongoDB Manager")
        self.client = MongoClient(MONGO_URI, maxPoolSize=100, socketTimeoutMS=5000, connectTimeoutMS=5000)
        self.db = self.client[DB_NAME]
        self._symbols_cache = None
        self._symbols_last_updated = 0
        self._cache_ttl = 30
        logger.info("✅ MongoDB Manager initialized successfully")

    def get_historical_data(self, symbol, limit=10):
        """Get historical data for a symbol - ADDED BACK METHOD"""
        try:
            logger.debug(f"📚 Getting historical data for {symbol}, limit: {limit}")
            collection_name = self.get_collection_name_for_symbol(symbol)
            if not collection_name:
                logger.debug(f"❌ No collection found for {symbol} in historical data fetch")
                return []
            
            if collection_name not in self.db.list_collection_names():
                logger.debug(f"❌ Collection {collection_name} not found in database for historical data")
                return []
            
            # Fetch historical documents
            cursor = self.db[collection_name].find(
                {},
                {'stock_name': 1, 'right': 1, 'ltt': 1, 'bQty': 1, 'sQty': 1, 'last': 1}
            ).sort("ltt", DESCENDING).limit(limit)
            
            historical_data = list(cursor)
            logger.debug(f"📚 Retrieved {len(historical_data)} historical records for {symbol}")
            
            return historical_data
            
        except Exception as e:
            logger.error(f"❌ Error getting historical data for {symbol}: {e}")
            return []

    def extract_stock_name_from_collection(self, collection_name):
        """Extract stock symbol from collection name like 'ABB INDIA LIMITED_5300_call'"""
        try:
            logger.debug(f"🔍 Extracting stock name from: {collection_name}")
            # Remove the _call or _put suffix and strike price
            if collection_name.endswith('_call'):
                base_name = collection_name[:-5]  # Remove '_call'
            elif collection_name.endswith('_put'):
                base_name = collection_name[:-4]  # Remove '_put'
            else:
                logger.debug(f"❌ Collection {collection_name} doesn't end with _call or _put")
                return None
            
            # Remove the strike price part (everything after last underscore before _call/_put)
            company_name = base_name.rsplit('_', 1)[0]
            
            # Convert company name to stock symbol
            symbol = COMPANY_TO_SYMBOL.get(company_name)
            if not symbol:
                logger.debug(f"⚠️ Company name not found in mapping: {company_name}")
                return None
                
            logger.debug(f"✅ Extracted symbol: {symbol} from company: {company_name}")
            return symbol
            
        except Exception as e:
            logger.error(f"❌ Error extracting stock name from {collection_name}: {e}")
            return None

    def get_all_symbols(self):
        """Dynamically discover all option symbols from collections"""
        now = time.time()
        if (self._symbols_cache is None or
            (now - self._symbols_last_updated) > self._cache_ttl):
            try:
                logger.info("🔄 REFRESHING symbols cache from MongoDB")
                
                # Add timeout protection
                start_time = time.time()
                timeout = 10  # 10 second timeout
                
                symbols = set()
                collections = self.db.list_collection_names()
                
                # Check timeout
                if time.time() - start_time > timeout:
                    logger.error("❌ TIMEOUT: MongoDB list_collection_names took too long")
                    return self._symbols_cache or []
                
                logger.info(f"📁 Found {len(collections)} total collections in database")
                
                option_collections = [c for c in collections if c.endswith("_call") or c.endswith("_put")]
                logger.info(f"📊 Found {len(option_collections)} option collections")
                
                processed_count = 0
                for col in option_collections:
                    # Check timeout periodically
                    processed_count += 1
                    if processed_count % 50 == 0 and time.time() - start_time > timeout:
                        logger.error("❌ TIMEOUT: Symbol extraction taking too long")
                        break
                    
                    try:
                        stock_symbol = self.extract_stock_name_from_collection(col)
                        if not stock_symbol:
                            logger.debug(f"❌ Could not extract symbol from {col}, skipping")
                            continue
                        
                        if col.endswith("_call"):
                            symbol = f"{stock_symbol}_call"
                        elif col.endswith("_put"):
                            symbol = f"{stock_symbol}_put"
                        else:
                            continue
                        symbols.add(symbol)
                        logger.debug(f"✅ Added symbol: {symbol}")
                    except Exception as e:
                        logger.error(f"❌ Error parsing collection {col}: {e}")
                        continue  # Skip this collection and continue
                
                self._symbols_cache = list(symbols)
                self._symbols_last_updated = now
                logger.info(f"✅ SYMBOLS CACHE REFRESHED: {len(self._symbols_cache)} symbols found in {time.time()-start_time:.2f}s")
                
            except Exception as e:
                logger.error(f"❌ CRITICAL ERROR refreshing symbols: {e}")
                return self._symbols_cache or []
        else:
            logger.debug(f"🔄 Using cached symbols: {len(self._symbols_cache)} symbols")
        return self._symbols_cache

    def force_refresh_symbols_cache(self):
        """Force refresh the symbols cache"""
        logger.warning("🔄 FORCE REFRESHING symbols cache")
        self._symbols_cache = None
        self._symbols_last_updated = 0
        return self.get_all_symbols()

    def get_collection_name_for_symbol(self, symbol):
        """Find the actual collection name for a given symbol"""
        try:
            logger.debug(f"🔍 Finding collection for symbol: {symbol}")
            if symbol.endswith("_call"):
                stock_symbol = symbol[:-5]
                option_type = "call"
            elif symbol.endswith("_put"):
                stock_symbol = symbol[:-4]
                option_type = "put"
            else:
                logger.warning(f"❌ Invalid symbol format: {symbol}")
                return None

            # Find the company name for this stock symbol
            company_name = None
            for company, sym in COMPANY_TO_SYMBOL.items():
                if sym == stock_symbol:
                    company_name = company
                    break
            
            if not company_name:
                logger.debug(f"⚠️ Company name not found for symbol: {stock_symbol}")
                return None

            collections = self.db.list_collection_names()
            logger.debug(f"📁 Searching through {len(collections)} collections for {symbol}")
            
            # Look for collections that match the pattern
            for col in collections:
                if col.endswith(f"_{option_type}"):
                    # Extract company name from collection
                    base_name = col[:-5] if option_type == "call" else col[:-4]
                    col_company_name = base_name.rsplit('_', 1)[0]
                    
                    if col_company_name == company_name:
                        logger.debug(f"✅ Found collection: {col} for symbol: {symbol}")
                        return col
            
            logger.debug(f"❌ Collection not found for {symbol} (company: {company_name})")
            return None
            
        except Exception as e:
            logger.error(f"❌ Error finding collection for {symbol}: {e}")
            return None

    def get_latest_market_data_batch(self, symbols):
        """Fetch market data for multiple symbols in batch"""
        try:
            logger.info(f"📊 BATCH FETCH: Getting data for {len(symbols)} symbols")
            results = {}
            successful_fetches = 0
            failed_fetches = 0
            
            for symbol in symbols:
                try:
                    logger.debug(f"🔍 Fetching data for: {symbol}")
                    collection_name = self.get_collection_name_for_symbol(symbol)
                    if not collection_name:
                        logger.debug(f"❌ No collection found for {symbol}")
                        results[symbol] = None
                        failed_fetches += 1
                        continue

                    if collection_name not in self.db.list_collection_names():
                        logger.debug(f"❌ Collection {collection_name} not found in database")
                        results[symbol] = None
                        failed_fetches += 1
                        continue

                    doc = self.db[collection_name].find_one(
                        {},
                        {'stock_name': 1, 'right': 1, 'ltt': 1, 'bQty': 1, 'sQty': 1, 'last': 1},
                        sort=[("ltt", DESCENDING)]
                    )
                    
                    if doc:
                        doc.setdefault('bQty', 0)
                        doc.setdefault('sQty', 0)
                        doc.setdefault('last', 0)
                        results[symbol] = doc
                        successful_fetches += 1
                        logger.debug(f"✅ Got data for {symbol}: bid={doc.get('bQty')}, ask={doc.get('sQty')}")
                    else:
                        logger.debug(f"❌ No document found for {symbol} in collection {collection_name}")
                        results[symbol] = None
                        failed_fetches += 1
                except Exception as e:
                    logger.error(f"❌ Error fetching data for {symbol}: {e}")
                    results[symbol] = None
                    failed_fetches += 1
                    continue
            
            logger.info(f"📊 BATCH FETCH COMPLETE: {successful_fetches} successful, {failed_fetches} failed")
            return results
            
        except Exception as e:
            logger.error(f"❌ CRITICAL ERROR in batch data fetch: {e}")
            return {symbol: None for symbol in symbols}

# --- Real-Time Bid-Ask Analyzer ---
class RealTimeBidAskAnalyzer:
    def __init__(self):
        logger.info("🔄 INITIALIZING RealTimeBidAskAnalyzer")
        self.order_history = defaultdict(list)
        # UPDATED: Added threshold_counts to track counts per stock
        self.leaderboard = defaultdict(lambda: {
            "total_score": 0, 
            "breakdown": defaultdict(int), 
            "reason": "",
            "threshold_counts": {  # NEW: Track threshold counts per stock
                "moderate": 0,
                "high": 0,
                "low_vol": 0
            }
        })
        self.sector_bullish_scores = defaultdict(lambda: {"total_score": 0, "stock_count": 0, "stocks": {}})
        self.sector_bearish_scores = defaultdict(lambda: {"total_score": 0, "stock_count": 0, "stocks": {}})
        self.max_history_per_stock = 10
        self._symbol_locks = defaultdict(asyncio.Lock)
        self.last_processed = defaultdict(float)
        self.processing_stats = defaultdict(lambda: {
            "processed_count": 0,
            "skipped_count": 0, 
            "last_score_change": 0,
            "data_changes": 0,
            "history_loaded": False
        })
        logger.info("✅ RealTimeBidAskAnalyzer initialized successfully")

    async def initialize_symbol_history(self, symbol, historical_data):
        """Initialize history with historical data"""
        async with self._symbol_locks[symbol]:
            try:
                logger.info(f"📚 INITIALIZING HISTORY for {symbol} with {len(historical_data)} records")
                if not historical_data:
                    logger.warning(f"❌ No historical data provided for {symbol}")
                    return
                
                for doc in historical_data:
                    history_point = {
                        'timestamp': datetime.now(),
                        'bid_qty': float(doc.get("bQty", 0)),
                        'ask_qty': float(doc.get("sQty", 0)),
                        'last_price': float(doc.get("last", 0)),
                    }
                    self.order_history[symbol].append(history_point)
                
                self.order_history[symbol] = self.order_history[symbol][-self.max_history_per_stock:]
                self.processing_stats[symbol]["history_loaded"] = True
                
                logger.info(f"✅ HISTORY LOADED for {symbol}: {len(historical_data)} points, current history size: {len(self.order_history[symbol])}")
                
            except Exception as e:
                logger.error(f"❌ Error initializing history for {symbol}: {e}")

    async def process_single_symbol(self, symbol, depth):
        """Process a single symbol's data in real-time"""
        logger.debug(f"🔍 PROCESSING SYMBOL: {symbol}")
        if depth is None:
            logger.debug(f"❌ No depth data for {symbol}, skipping")
            return False, 0, ""
        
        async with self._symbol_locks[symbol]:
            try:
                now = time.time()
                
                if now - self.last_processed[symbol] < 0.05:
                    self.processing_stats[symbol]["skipped_count"] += 1
                    logger.debug(f"⏭️ Skipping {symbol} - too soon since last processing")
                    return False, 0, ""
                
                self.last_processed[symbol] = now
                self.processing_stats[symbol]["processed_count"] += 1
                logger.debug(f"🔄 Processing {symbol} (count: {self.processing_stats[symbol]['processed_count']})")
                
                current = {
                    'timestamp': datetime.now(),
                    'bid_qty': float(depth.get("bQty", 0)),
                    'ask_qty': float(depth.get("sQty", 0)),
                    'last_price': float(depth.get("last", 0)),
                }
                
                logger.debug(f"📊 {symbol} data - bid: {current['bid_qty']}, ask: {current['ask_qty']}, last: {current['last_price']}")
                
                if current['bid_qty'] > 0 or current['ask_qty'] > 0:
                    self.processing_stats[symbol]["data_changes"] += 1
                    logger.debug(f"📈 {symbol} has non-zero data")
                
                if current['bid_qty'] == 0 and current['ask_qty'] == 0:
                    logger.debug(f"❌ {symbol} has zero bid/ask, skipping")
                    return False, 0, ""
                
                history = self.order_history[symbol]
                history.append(current)
                logger.debug(f"📝 Added to {symbol} history, size: {len(history)}")
                
                cutoff_time = now - 30
                self.order_history[symbol] = [
                    s for s in history if s['timestamp'].timestamp() > cutoff_time
                ][-self.max_history_per_stock:]
                
                logger.debug(f"🧹 Cleaned {symbol} history, new size: {len(self.order_history[symbol])}")
                
                score, reason, score_type = self._calculate_multi_threshold_score(symbol, self.order_history[symbol])
                logger.debug(f"🎯 {symbol} scoring result: score={score}, reason='{reason}', type='{score_type}'")
                
                if score != 0:
                    # UPDATED: Increment threshold count for this stock
                    if score_type in ["moderate", "high", "low_vol"]:
                        self.leaderboard[symbol]["threshold_counts"][score_type] += 1
                    
                    self.leaderboard[symbol]["total_score"] += score
                    self.leaderboard[symbol]["breakdown"][reason] += score
                    self.leaderboard[symbol]["reason"] = score_type  # Store the score type
                    self.processing_stats[symbol]["last_score_change"] = now
                    
                    # Update sector scores for both CALL and PUT options
                    stock_name = symbol[:-5] if symbol.endswith("_call") else symbol[:-4]
                    
                    if symbol.endswith("_call"):
                        # CALL options - positive scores contribute to bullish sentiment
                        if score > 0:
                            self._update_sector_scores(stock_name, score, "bullish")
                    elif symbol.endswith("_put"):
                        # PUT options - negative scores contribute to bearish sentiment
                        if score < 0:
                            self._update_sector_scores(stock_name, abs(score), "bearish")
                    
                    logger.info(f"🎯 SCORE for {symbol}: {score} ({reason}) - Type: {score_type} - Total: {self.leaderboard[symbol]['total_score']}")
                    return True, score, score_type
                else:
                    logger.debug(f"📊 {symbol} no score change: {reason}")
                    return False, 0, ""
                
            except Exception as e:
                logger.error(f"❌ Error processing {symbol}: {e}")
                return False, 0, ""

    def _calculate_multi_threshold_score(self, symbol, history):
        """Calculate score using multiple thresholds"""
        logger.debug(f"🧮 Calculating multi-threshold score for {symbol}, history size: {len(history)}")
        if len(history) < 2:
            reason = f"insufficient_history_{len(history)}"
            logger.debug(f"❌ {symbol}: {reason}")
            return 0, reason, ""

        oldest = history[0]
        latest = history[-1]
        
        bid_change = latest['bid_qty'] - oldest['bid_qty']
        ask_change = latest['ask_qty'] - oldest['ask_qty']
        price_change = latest['last_price'] - oldest['last_price']
        price_change_percent = price_change / oldest['last_price'] if oldest['last_price'] > 0 else 0
        
        logger.debug(f"📊 {symbol} changes - bid: {bid_change}, ask: {ask_change}, price: {price_change} ({price_change_percent:.2%})")

        # THRESHOLD 1: Moderate (original)
        moderate_vol_threshold = 2
        moderate_price_threshold = 0.005  # 0.5%
        
        # THRESHOLD 2: High sensitivity
        high_vol_threshold = 5
        high_price_threshold = 0.01  # 1%
        
        # THRESHOLD 3: Low volume but high price movement
        low_vol_threshold = 0.5
        low_price_threshold = 1.0  # 100% - for very large price moves
        
        # Check Threshold 1: Moderate
        if (abs(bid_change) > moderate_vol_threshold or abs(ask_change) > moderate_vol_threshold) and abs(price_change_percent) > moderate_price_threshold:
            if bid_change > moderate_vol_threshold and price_change > 0:
                return 1, "bid_increase_price_up_moderate", "moderate"
            elif bid_change < -moderate_vol_threshold and price_change < 0:
                return -1, "bid_decrease_price_down_moderate", "moderate"
            elif ask_change < -moderate_vol_threshold and price_change > 0:
                return 1, "ask_decrease_price_up_moderate", "moderate"
            elif ask_change > moderate_vol_threshold and price_change < 0:
                return -1, "ask_increase_price_down_moderate", "moderate"

        # Check Threshold 2: High
        if (abs(bid_change) > high_vol_threshold or abs(ask_change) > high_vol_threshold) and abs(price_change_percent) > high_price_threshold:
            if bid_change > high_vol_threshold and price_change > 0:
                return 1, "bid_increase_price_up_high", "high"
            elif bid_change < -high_vol_threshold and price_change < 0:
                return -1, "bid_decrease_price_down_high", "high"
            elif ask_change < -high_vol_threshold and price_change > 0:
                return 1, "ask_decrease_price_up_high", "high"
            elif ask_change > high_vol_threshold and price_change < 0:
                return -1, "ask_increase_price_down_high", "high"

        # Check Threshold 3: Low volume but high price movement
        if (abs(bid_change) > low_vol_threshold or abs(ask_change) > low_vol_threshold) and abs(price_change_percent) > low_price_threshold:
            if bid_change > low_vol_threshold and price_change > 0:
                return 1, "bid_increase_price_up_lowvol", "low_vol"
            elif bid_change < -low_vol_threshold and price_change < 0:
                return -1, "bid_decrease_price_down_lowvol", "low_vol"
            elif ask_change < -low_vol_threshold and price_change > 0:
                return 1, "ask_decrease_price_up_lowvol", "low_vol"
            elif ask_change > low_vol_threshold and price_change < 0:
                return -1, "ask_increase_price_down_lowvol", "low_vol"

        reason = "no_significant_change"
        logger.debug(f"❌ {symbol}: {reason}")
        return 0, reason, ""

    def _update_sector_scores(self, stock_name, score, score_type):
        """Update sector scores based on symbol updates"""
        logger.debug(f"🏢 Updating sector scores for {stock_name}, type: {score_type}, score: {score}")
        for sector, stocks in SECTOR_MAPPING.items():
            if stock_name in stocks:
                if score_type == "bullish":
                    # Initialize sector if not exists
                    if stock_name not in self.sector_bullish_scores[sector]["stocks"]:
                        self.sector_bullish_scores[sector]["stocks"][stock_name] = 0
                    
                    # Update stock score in sector
                    self.sector_bullish_scores[sector]["stocks"][stock_name] += score
                    
                    # Recalculate total sector score
                    total_sector_score = sum(self.sector_bullish_scores[sector]["stocks"].values())
                    stock_count = len([s for s in self.sector_bullish_scores[sector]["stocks"].values() if s > 0])
                    
                    self.sector_bullish_scores[sector]["total_score"] = total_sector_score
                    self.sector_bullish_scores[sector]["stock_count"] = stock_count
                    logger.debug(f"📈 Updated bullish sector {sector}: total={total_sector_score}, stocks={stock_count}")
                
                elif score_type == "bearish":
                    # Initialize sector if not exists
                    if stock_name not in self.sector_bearish_scores[sector]["stocks"]:
                        self.sector_bearish_scores[sector]["stocks"][stock_name] = 0
                    
                    # Update stock score in sector
                    self.sector_bearish_scores[sector]["stocks"][stock_name] += score
                    
                    # Recalculate total sector score
                    total_sector_score = sum(self.sector_bearish_scores[sector]["stocks"].values())
                    stock_count = len([s for s in self.sector_bearish_scores[sector]["stocks"].values() if s > 0])
                    
                    self.sector_bearish_scores[sector]["total_score"] = total_sector_score
                    self.sector_bearish_scores[sector]["stock_count"] = stock_count
                    logger.debug(f"📉 Updated bearish sector {sector}: total={total_sector_score}, stocks={stock_count}")
                
                break

    def get_sector_leaderboard(self, score_type="bullish"):
        """Get ranked sector leaderboard for bullish or bearish scores"""
        logger.debug(f"🏢 Getting {score_type} sector leaderboard")
        if score_type == "bullish":
            sector_scores = self.sector_bullish_scores
        else:
            sector_scores = self.sector_bearish_scores
        
        sectors_data = []
        for sector, data in sector_scores.items():
            sectors_data.append({
                "sector": sector,
                "total_score": data["total_score"],
                "stock_count": data["stock_count"],
                "stocks": data["stocks"],
                "type": score_type
            })
        
        # Sort by total score descending
        sectors_data.sort(key=lambda x: x["total_score"], reverse=True)
        logger.debug(f"🏢 {score_type} leaderboard has {len(sectors_data)} sectors")
        return sectors_data

# --- WebSocket Manager for Real-Time Updates ---
class WebSocketManager:
    def __init__(self):
        logger.info("🔄 INITIALIZING WebSocket Manager")
        self.active_connections = set()
        self._connection_lock = asyncio.Lock()
        logger.info("✅ WebSocket Manager initialized successfully")

    async def connect(self, websocket: WebSocket):
        logger.info("🔌 WEBSOCKET CONNECT: Starting connection process")
        try:
            await websocket.accept()
            logger.info("✅ WebSocket accept completed")
            async with self._connection_lock:
                self.active_connections.add(websocket)
            logger.info(f"🔌 WebSocket connected. Total: {len(self.active_connections)}")
        except Exception as e:
            logger.error(f"❌ WebSocket connect error: {e}")
            raise

    async def disconnect(self, websocket: WebSocket):
        logger.info("🔌 WEBSOCKET DISCONNECT: Starting disconnect process")
        async with self._connection_lock:
            if websocket in self.active_connections:
                self.active_connections.remove(websocket)
                logger.info(f"🔌 WebSocket disconnected. Total: {len(self.active_connections)}")
            else:
                logger.warning("🔌 WebSocket not found in active connections during disconnect")

    async def broadcast(self, data: str):
        """Broadcast to all connected WebSockets with error handling"""
        if not self.active_connections:
            logger.warning("📡 BROADCAST: No active connections to broadcast to")
            return
            
        disconnected = []
        async with self._connection_lock:
            connections = list(self.active_connections)
        
        logger.info(f"📡 BROADCAST: Starting broadcast to {len(connections)} connections")
        logger.debug(f"📡 BROADCAST DATA: {data[:200]}...")  # Log first 200 chars
        
        success_count = 0
        error_count = 0
        
        for connection in connections:
            try:
                logger.debug(f"📡 SENDING to connection {id(connection)}")
                await connection.send_text(data)
                logger.debug(f"✅ SENT successfully to connection {id(connection)}")
                success_count += 1
            except Exception as e:
                logger.error(f"❌ WebSocket send error to connection {id(connection)}: {e}")
                error_count += 1
                disconnected.append(connection)
        
        logger.info(f"📡 BROADCAST COMPLETE: {success_count} successful, {error_count} failed")
        
        if disconnected:
            async with self._connection_lock:
                for connection in disconnected:
                    if connection in self.active_connections:
                        self.active_connections.remove(connection)
            logger.info(f"🗑️ Removed {len(disconnected)} disconnected WebSockets")

    async def broadcast_leaderboard_update(self, symbol, leaderboard_data):
        """Broadcast a single symbol update"""
        logger.info(f"📡 BROADCAST LEADERBOARD: Preparing update for {symbol}")
        message = json.dumps({
            "symbol": symbol,
            "score": leaderboard_data["total_score"],
            "breakdown": dict(leaderboard_data["breakdown"]),
            "reason": leaderboard_data.get("reason", ""),
            "threshold_counts": leaderboard_data.get("threshold_counts", {}),  # NEW: Include threshold counts
            "timestamp": datetime.now().isoformat()
        })
        logger.debug(f"📡 LEADERBOARD MESSAGE: {message}")
        await self.broadcast(message)

    async def broadcast_full_leaderboard(self, analyzer):
        """Broadcast the entire leaderboard state"""
        logger.info("📡 BROADCAST FULL LEADERBOARD: Starting")
        leaderboard_data = []
        for symbol, info in analyzer.leaderboard.items():
            leaderboard_data.append({
                "symbol": symbol,
                "score": info["total_score"],
                "breakdown": dict(info["breakdown"]),
                "reason": info.get("reason", ""),
                "threshold_counts": info.get("threshold_counts", {})  # NEW: Include threshold counts
            })
        
        message = json.dumps({
            "type": "full_leaderboard",
            "data": leaderboard_data,
            "timestamp": datetime.now().isoformat()
        })
        logger.debug(f"📡 FULL LEADERBOARD MESSAGE: {len(leaderboard_data)} symbols, size: {len(message)} bytes")
        await self.broadcast(message)

    async def broadcast_sector_leaderboard(self, analyzer):
        """Broadcast both bullish and bearish sector leaderboard updates"""
        logger.info("📡 BROADCAST SECTOR LEADERBOARD: Starting")
        bullish_data = analyzer.get_sector_leaderboard("bullish")
        bearish_data = analyzer.get_sector_leaderboard("bearish")
        
        message = json.dumps({
            "type": "sector_leaderboard",
            "bullish": bullish_data,
            "bearish": bearish_data,
            "timestamp": datetime.now().isoformat()
        })
        logger.debug(f"📡 SECTOR LEADERBOARD MESSAGE: {len(bullish_data)} bullish, {len(bearish_data)} bearish sectors")
        await self.broadcast(message)

# --- Global Instances ---
logger.info("🔄 CREATING global instances")
mongo_manager = RealTimeMongoDBManager()
analyzer = RealTimeBidAskAnalyzer()
ws_manager = WebSocketManager()
logger.info("✅ Global instances created successfully")

# --- Real-Time Market Data Feed ---
async def real_time_feed():
    """Fetch and process market data in real-time"""
    logger.info("🚀 STARTING real-time feed")
    redis = Redis.from_url(REDIS_URI, decode_responses=True)
    iteration = 0
    history_initialized = False
    last_full_broadcast = 0
    last_sector_broadcast = 0
    consecutive_failures = 0
    max_consecutive_failures = 3
    
    while True:
        try:
            iteration += 1
            logger.info(f"🔄 FEED ITERATION {iteration} started")
            
            # Force cache refresh if we've had consecutive failures
            if consecutive_failures >= max_consecutive_failures:
                logger.warning("🔄 Too many consecutive failures, forcing cache refresh")
                all_symbols = mongo_manager.force_refresh_symbols_cache()
                consecutive_failures = 0
            else:
                all_symbols = mongo_manager.get_all_symbols()
            
            if not all_symbols:
                logger.warning("❌ No symbols found, waiting...")
                consecutive_failures += 1
                await asyncio.sleep(2)
                continue
            
            # Reset failure counter on successful symbol fetch
            consecutive_failures = 0
            logger.info(f"📊 Found {len(all_symbols)} symbols to process")
            
            if not history_initialized:
                logger.info("📚 INITIALIZING HISTORICAL DATA...")
                history_tasks = []
                symbols_with_data = 0
                symbols_without_data = 0
                
                for symbol in all_symbols:
                    try:
                        logger.debug(f"📚 Getting historical data for {symbol}")
                        historical_data = await asyncio.get_event_loop().run_in_executor(
                            None, 
                            lambda s=symbol: mongo_manager.get_historical_data(s, limit=3)
                        )
                        if historical_data:
                            logger.debug(f"✅ Got {len(historical_data)} historical records for {symbol}")
                            history_tasks.append(analyzer.initialize_symbol_history(symbol, historical_data))
                            symbols_with_data += 1
                        else:
                            logger.debug(f"❌ No historical data for {symbol}")
                            symbols_without_data += 1
                    except Exception as e:
                        logger.error(f"❌ Error getting historical data for {symbol}: {e}")
                        symbols_without_data += 1
                        continue
                
                logger.info(f"📚 Historical data summary: {symbols_with_data} with data, {symbols_without_data} without data")
                
                if history_tasks:
                    logger.info(f"🚀 Initializing {len(history_tasks)} symbol histories")
                    await asyncio.gather(*history_tasks, return_exceptions=True)
                history_initialized = True
                logger.info("✅ HISTORICAL DATA LOADING COMPLETE!")
                
                # Send initial data to all connected clients
                logger.info("📡 Sending initial data to WebSocket clients")
                await ws_manager.broadcast_full_leaderboard(analyzer)
                await ws_manager.broadcast_sector_leaderboard(analyzer)
                logger.info("✅ Initial data sent to WebSocket clients")
            
            logger.info(f"🔄 Iteration {iteration}: Processing {len(all_symbols)} symbols")
            start_time = time.time()
            processed_count = 0
            score_updates = 0
            
            batch_size = 50
            symbol_batches = [all_symbols[i:i + batch_size] for i in range(0, len(all_symbols), batch_size)]
            logger.info(f"📦 Split into {len(symbol_batches)} batches of size {batch_size}")
            
            # Send full leaderboard every iteration to ensure frontend has data
            logger.info("📢 Sending full leaderboard update every iteration")
            await ws_manager.broadcast_full_leaderboard(analyzer)
            last_full_broadcast = time.time()
            
            for batch_idx, batch in enumerate(symbol_batches):
                try:
                    logger.info(f"📦 Processing batch {batch_idx+1}/{len(symbol_batches)} with {len(batch)} symbols")
                    batch_data = await asyncio.get_event_loop().run_in_executor(
                        None,
                        lambda s=batch: mongo_manager.get_latest_market_data_batch(s)
                    )
                    
                    batch_tasks = []
                    symbols_with_data = 0
                    for symbol in batch:
                        try:
                            if batch_data.get(symbol):
                                logger.debug(f"✅ Got data for {symbol}, creating task")
                                task = asyncio.create_task(process_symbol_with_broadcast(symbol, batch_data[symbol], iteration))
                                batch_tasks.append(task)
                                symbols_with_data += 1
                            else:
                                logger.debug(f"❌ No data for {symbol} in batch")
                        except Exception as e:
                            logger.error(f"❌ Error processing symbol {symbol} in batch: {e}")
                            continue
                    
                    logger.info(f"📊 Batch {batch_idx+1}: {symbols_with_data}/{len(batch)} symbols have data")
                    
                    if batch_tasks:
                        logger.info(f"🚀 Executing {len(batch_tasks)} tasks in batch {batch_idx+1}")
                        batch_results = await asyncio.gather(*batch_tasks, return_exceptions=True)
                        # Count successful processing
                        for result in batch_results:
                            if isinstance(result, Exception):
                                logger.error(f"❌ Batch task error: {result}")
                            elif result is not None and result[0]:  # result is (score_changed, score, reason)
                                processed_count += 1
                                if result[0]:
                                    score_updates += 1
                        logger.info(f"📊 Batch {batch_idx+1} results: {processed_count} processed, {score_updates} score updates")
                    else:
                        logger.warning(f"❌ No tasks created for batch {batch_idx+1}")
                except Exception as batch_error:
                    logger.error(f"❌ Batch {batch_idx+1} error: {batch_error}")
                    continue  # Continue with next batch
            
            current_time = time.time()
            
            # Broadcast sector leaderboard every 30 seconds
            if current_time - last_sector_broadcast > 30:
                logger.info("🏢 Sending sector leaderboard update")
                await ws_manager.broadcast_sector_leaderboard(analyzer)
                last_sector_broadcast = current_time
                logger.info("✅ Sent sector leaderboard update to all clients")
            
            iteration_time = time.time() - start_time
            non_zero_scores = [s for s, info in analyzer.leaderboard.items() if info['total_score'] != 0]
            active_connections = len(ws_manager.active_connections)
            
            logger.info(f"📊 ITERATION {iteration} COMPLETE: Processed {processed_count}/{len(all_symbols)}, Score Updates: {score_updates}, Time: {iteration_time:.2f}s")
            logger.info(f"📈 Active: {len(non_zero_scores)} symbols with scores, {active_connections} WebSocket connections")
            
            if non_zero_scores:
                top_scores = sorted(non_zero_scores, 
                                  key=lambda s: abs(analyzer.leaderboard[s]['total_score']), 
                                  reverse=True)[:3]
                for symbol in top_scores:
                    score = analyzer.leaderboard[symbol]['total_score']
                    reason = analyzer.leaderboard[symbol].get('reason', 'unknown')
                    threshold_counts = analyzer.leaderboard[symbol].get('threshold_counts', {})
                    logger.info(f"   🏆 {symbol}: {score} ({reason}) - Thresholds: {threshold_counts}")
            else:
                logger.warning("❌ No symbols with non-zero scores!")
            
            sleep_time = max(0.1, 1.0 - iteration_time)
            logger.debug(f"💤 Sleeping for {sleep_time:.2f}s")
            await asyncio.sleep(sleep_time)
            
        except Exception as e:
            logger.error(f"❌ FEED ERROR: {e}")
            consecutive_failures += 1
            await asyncio.sleep(2)

async def process_symbol_with_broadcast(symbol, doc, iteration):
    """Process a single symbol and broadcast if score changed"""
    try:
        logger.debug(f"🎯 PROCESSING WITH BROADCAST: {symbol}")
        previous_score = analyzer.leaderboard[symbol]["total_score"]
        score_changed, current_score, score_type = await analyzer.process_single_symbol(symbol, doc)
        
        logger.debug(f"📊 {symbol} - previous: {previous_score}, current: {current_score}, changed: {score_changed}, type: {score_type}")
        
        # ALWAYS broadcast the current state, not just when score changes
        # This ensures frontend always has the latest data
        if score_changed or (current_score != 0 and iteration % 3 == 0) or True:  # Always send data
            logger.info(f"📡 Broadcasting update for {symbol} (score changed: {score_changed})")
            await ws_manager.broadcast_leaderboard_update(symbol, analyzer.leaderboard[symbol])
            
            # Broadcast sector update for both CALL and PUT scores
            if score_changed:
                logger.info(f"🏢 Broadcasting sector update due to score change for {symbol}")
                await ws_manager.broadcast_sector_leaderboard(analyzer)
            
            return True, current_score, score_type
        
        return score_changed, current_score, score_type
        
    except Exception as e:
        logger.error(f"❌ Error in process_symbol_with_broadcast for {symbol}: {e}")
        return False, 0, ""

# --- FastAPI Lifespan Manager ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("🚀 STARTING application lifespan")
    feed_task = asyncio.create_task(real_time_feed())
    logger.info("✅ Real-time feed task created")
    yield
    logger.info("🛑 STOPPING application lifespan")
    feed_task.cancel()
    try:
        await feed_task
    except asyncio.CancelledError:
        pass
    logger.info("✅ Real-time feed stopped")

# --- FastAPI App ---
app = FastAPI(lifespan=lifespan)

# Mount static files
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    logger.info("🔌 WEBSOCKET ENDPOINT: New WebSocket connection attempt")
    await ws_manager.connect(websocket)
    try:
        logger.info("🔌 WEBSOCKET ENDPOINT: Sending connected message")
        await websocket.send_text(json.dumps({
            "type": "connected",
            "message": "WebSocket connected successfully",
            "timestamp": datetime.now().isoformat()
        }))
        logger.info("✅ WebSocket connection established and connected message sent")
        
        logger.info("🔌 WEBSOCKET ENDPOINT: Sending initial data to client")
        await ws_manager.broadcast_full_leaderboard(analyzer)
        await ws_manager.broadcast_sector_leaderboard(analyzer)
        logger.info("✅ Initial data sent to WebSocket client")
        
        while True:
            try:
                logger.debug("🔌 WEBSOCKET ENDPOINT: Waiting for message from client")
                data = await asyncio.wait_for(websocket.receive_text(), timeout=30.0)
                logger.info(f"📨 WEBSOCKET RECEIVED: {data}")
                
                if data == "ping":
                    logger.debug("🏓 WEBSOCKET: Received ping, sending pong")
                    await websocket.send_text(json.dumps({
                        "type": "pong",
                        "timestamp": datetime.now().isoformat()
                    }))
                    logger.debug("🏓 WEBSOCKET: Sent pong response")
                    
            except asyncio.TimeoutError:
                logger.debug("⏰ WEBSOCKET: Timeout waiting for message, sending ping")
                try:
                    await websocket.send_text(json.dumps({
                        "type": "ping",
                        "timestamp": datetime.now().isoformat()
                    }))
                    logger.debug("🏓 WEBSOCKET: Sent ping keepalive")
                except Exception as e:
                    logger.error(f"❌ WEBSOCKET: Error sending ping: {e}")
                    break
            except WebSocketDisconnect:
                logger.info("🔌 WEBSOCKET: Client disconnected normally")
                break
            except Exception as e:
                logger.error(f"❌ WEBSOCKET: Error in message handling: {e}")
                break
                
    except WebSocketDisconnect:
        logger.info("🔌 WEBSOCKET ENDPOINT: WebSocket client disconnected normally")
    except Exception as e:
        logger.error(f"❌ WEBSOCKET ENDPOINT: Error in WebSocket endpoint: {e}")
    finally:
        logger.info("🔌 WEBSOCKET ENDPOINT: Cleaning up connection")
        await ws_manager.disconnect(websocket)
        logger.info("🔌 WEBSOCKET ENDPOINT: Connection cleaned up")

@app.get("/")
async def dashboard():
    logger.info("🌐 Serving dashboard page")
    return HTMLResponse("""
    <html>
    <head>
        <title>Live Market Dashboard - MULTI-THRESHOLD</title>
        <style>
            body { font-family: Arial, sans-serif; margin: 20px; background: #0f0f0f; color: #fff; }
            table { width: 100%; border-collapse: collapse; font-size: 14px; }
            th, td { padding: 8px 12px; text-align: left; border-bottom: 1px solid #333; }
            th { background: #1a1a1a; color: #fff; }
            .positive { color: #00ff00; font-weight: bold; }
            .negative { color: #ff4444; font-weight: bold; }
            .header { background: #1a1a1a; padding: 15px; margin-bottom: 20px; border-radius: 5px; }
            .symbol { color: #66ccff; }
            .type-call { color: #00ff00; }
            .type-put { color: #ff4444; }
            #status { color: #ffaa00; margin: 10px 0; }
            .breakdown { font-size: 12px; color: #888; }
            .stats { background: #1a1a1a; padding: 10px; margin: 10px 0; border-radius: 5px; }
            .highlight { background: #2a2a2a; transition: background 0.5s; }
            .connection-good { color: #00ff00; }
            .connection-warning { color: #ffaa00; }
            .connection-bad { color: #ff4444; }
            .controls { margin: 10px 0; }
            .filter-btn, .sort-btn, .threshold-filter-btn { background: #333; color: white; border: 1px solid #555; padding: 5px 10px; margin: 2px; cursor: pointer; border-radius: 3px; }
            .filter-btn.active, .sort-btn.active, .threshold-filter-btn.active { background: #555; border-color: #777; }
            .nav-tabs { display: flex; margin-bottom: 20px; border-bottom: 1px solid #333; }
            .nav-tab { padding: 10px 20px; cursor: pointer; border: 1px solid transparent; border-bottom: none; margin-right: 5px; border-radius: 5px 5px 0 0; }
            .nav-tab.active { background: #1a1a1a; border-color: #333; border-bottom: 1px solid #0f0f0f; margin-bottom: -1px; }
            .tab-content { display: none; }
            .tab-content.active { display: block; }
            .sector-bullish { color: #00ff00; }
            .sector-bearish { color: #ff4444; }
            .sector-neutral { color: #ffaa00; }
            .stock-list { font-size: 12px; color: #888; margin-top: 5px; }
            .sector-filter { background: #1a1a1a; padding: 15px; margin: 10px 0; border-radius: 5px; }
            .sector-checkbox { margin: 5px 10px; display: inline-block; }
            .sector-checkbox label { margin-left: 5px; cursor: pointer; }
            .all-stocks-list { max-height: 300px; overflow-y: auto; margin-top: 10px; border: 1px solid #333; padding: 10px; border-radius: 5px; }
            .stock-item { display: flex; justify-content: space-between; padding: 5px 0; border-bottom: 1px solid #333; }
            .stock-item:last-child { border-bottom: none; }
            .stock-score { color: #00ff00; font-weight: bold; }
            .stock-score-bearish { color: #ff4444; font-weight: bold; }
            .sector-stocks { max-height: 200px; overflow-y: auto; }
            .sector-type-tabs { display: flex; margin: 10px 0; }
            .sector-type-tab { padding: 8px 16px; cursor: pointer; border: 1px solid #333; margin-right: 5px; border-radius: 5px; }
            .sector-type-tab.active { background: #333; border-color: #555; }
            .recent-activity { background: rgba(255, 255, 0, 0.2) !important; border: 1px solid #ffaa00 !important; border-radius: 3px !important; margin: 2px 0 !important; padding: 3px 5px !important; }
            .reason-moderate { color: #ffaa00; }
            .reason-high { color: #00ff00; font-weight: bold; }
            .reason-low_vol { color: #ff4444; font-weight: bold; }
            .threshold-counts { font-size: 11px; color: #888; margin-top: 3px; }
            .threshold-moderate { color: #ffaa00; }
            .threshold-high { color: #00ff00; }
            .threshold-low_vol { color: #ff4444; }
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🏆 LIVE MARKET DASHBOARD - MULTI-THRESHOLD SCORING</h1>
            <div class="nav-tabs">
                <div class="nav-tab active" data-tab="stocks">Stock Leaderboard</div>
                <div class="nav-tab" data-tab="sectors">Sector Analysis</div>
            </div>
            <div id="status">Connecting to WebSocket...</div>
            <div id="timestamp">Last Updated: --</div>
            <div class="stats">
                <span>Connected Symbols: <span id="symbolCount">0</span></span> | 
                <span>Total Updates: <span id="updateCount">0</span></span> |
                <span>Non-Zero Scores: <span id="nonZeroCount">0</span></span> |
                <span>WebSocket: <span id="connectionStatus">Disconnected</span></span> |
                <span>Last Ping: <span id="lastPing">--</span></span>
            </div>
            <div class="controls">
                <strong>Filter Type:</strong>
                <button class="filter-btn active" data-type="ALL">ALL</button>
                <button class="filter-btn" data-type="CALL">CALL</button>
                <button class="filter-btn" data-type="PUT">PUT</button>
                
                <strong style="margin-left: 20px;">Sort Score:</strong>
                <button class="sort-btn active" data-sort="desc">High to Low</button>
                <button class="sort-btn" data-sort="asc">Low to High</button>
                
                <!-- NEW: Threshold Filter -->
                <strong style="margin-left: 20px;">Threshold Filter:</strong>
                <button class="threshold-filter-btn active" data-threshold="ALL">ALL</button>
                <button class="threshold-filter-btn" data-threshold="MODERATE">🟡 Moderate</button>
                <button class="threshold-filter-btn" data-threshold="HIGH">🟢 High</button>
                <button class="threshold-filter-btn" data-threshold="LOW_VOL">🔴 Low Vol</button>
                <button class="threshold-filter-btn" data-threshold="MIXED">Mixed</button>
            </div>
            <div class="stats">
                <strong>Scoring Types:</strong>
                <span class="reason-moderate">🟡 Moderate</span> |
                <span class="reason-high">🟢 High</span> |
                <span class="reason-low_vol">🔴 Low Vol</span>
            </div>
        </div>
        
        <!-- Stock Leaderboard Tab -->
        <div id="stocks-tab" class="tab-content active">
            <table id="leaderboard">
                <thead>
                    <tr>
                        <th>Rank</th>
                        <th>Symbol</th>
                        <th>Type</th>
                        <th>Score</th>
                        <th>Reason</th>
                        <th>Threshold Counts</th>
                        <th>Activity</th>
                        <th>Last Change</th>
                    </tr>
                </thead>
                <tbody id="leaderboardBody">
                    <tr id="noData">
                        <td colspan="8" style="text-align: center; color: #888;">Waiting for data...</td>
                    </tr>
                </tbody>
            </table>
        </div>

        <!-- Sector Analysis Tab -->
        <div id="sectors-tab" class="tab-content">
            <div class="sector-filter">
                <strong>Filter Sectors:</strong>
                <div id="sectorFilters">
                    <!-- Sector checkboxes will be populated here -->
                </div>
                <button id="selectAllSectors" class="filter-btn">Select All</button>
                <button id="deselectAllSectors" class="filter-btn">Deselect All</button>
            </div>
            
            <div class="sector-type-tabs">
                <div class="sector-type-tab active" data-type="bullish">Bullish Sectors (CALL)</div>
                <div class="sector-type-tab" data-type="bearish">Bearish Sectors (PUT)</div>
            </div>
            
            <table id="sectorLeaderboard">
                <thead>
                    <tr>
                        <th>Rank</th>
                        <th>Sector</th>
                        <th id="scoreHeader">Bullish Score</th>
                        <th>Active Stocks</th>
                        <th>Trend</th>
                        <th>All Stocks & Scores</th>
                    </tr>
                </thead>
                <tbody id="sectorLeaderboardBody">
                    <tr id="noSectorData">
                        <td colspan="6" style="text-align: center; color: #888;">Waiting for sector data...</td>
                    </tr>
                </tbody>
            </table>
        </div>

        <script>
            let ws = null;
            let reconnectAttempts = 0;
            let maxReconnectAttempts = 5;
            const leaderboardBody = document.getElementById('leaderboardBody');
            const sectorLeaderboardBody = document.getElementById('sectorLeaderboardBody');
            const timestamp = document.getElementById('timestamp');
            const status = document.getElementById('status');
            const symbolCount = document.getElementById('symbolCount');
            const updateCount = document.getElementById('updateCount');
            const nonZeroCount = document.getElementById('nonZeroCount');
            const connectionStatus = document.getElementById('connectionStatus');
            const lastPing = document.getElementById('lastPing');
            const sectorFilters = document.getElementById('sectorFilters');
            const scoreHeader = document.getElementById('scoreHeader');
            
            const symbolData = new Map();
            const bullishSectorData = new Map();
            const bearishSectorData = new Map();
            const stockData = new Map(); // Store all stock scores
            const recentActivity = new Map(); // Track recent score changes: symbol -> {timestamp, change}
            let totalUpdates = 0;
            let lastMessageTime = Date.now();
            let pingInterval;
            
            let currentFilter = 'ALL';
            let currentSort = 'desc';
            let currentThresholdFilter = 'ALL'; // NEW: Threshold filter
            let selectedSectors = new Set();
            let currentSectorType = 'bullish';

            // Initialize sector filters - HORIZONTAL LAYOUT
            const allSectors = """ + json.dumps(list(SECTOR_MAPPING.keys())) + """;
            function initializeSectorFilters() {
                sectorFilters.innerHTML = '';
                allSectors.forEach(sector => {
                    const checkbox = document.createElement('div');
                    checkbox.className = 'sector-checkbox';
                    checkbox.innerHTML = `
                        <input type="checkbox" id="sector-${sector}" value="${sector}" checked>
                        <label for="sector-${sector}">${sector}</label>
                    `;
                    sectorFilters.appendChild(checkbox);
                    
                    // Add event listener
                    checkbox.querySelector('input').addEventListener('change', function() {
                        if (this.checked) {
                            selectedSectors.add(this.value);
                        } else {
                            selectedSectors.delete(this.value);
                        }
                        renderSectorLeaderboard();
                    });
                    
                    selectedSectors.add(sector);
                });
                
                // Select All / Deselect All buttons
                document.getElementById('selectAllSectors').addEventListener('click', function() {
                    document.querySelectorAll('#sectorFilters input[type="checkbox"]').forEach(checkbox => {
                        checkbox.checked = true;
                        selectedSectors.add(checkbox.value);
                    });
                    renderSectorLeaderboard();
                });
                
                document.getElementById('deselectAllSectors').addEventListener('click', function() {
                    document.querySelectorAll('#sectorFilters input[type="checkbox"]').forEach(checkbox => {
                        checkbox.checked = false;
                        selectedSectors.delete(checkbox.value);
                    });
                    renderSectorLeaderboard();
                });
            }

            // Sector type tabs (Bullish/Bearish)
            document.querySelectorAll('.sector-type-tab').forEach(tab => {
                tab.addEventListener('click', function() {
                    document.querySelectorAll('.sector-type-tab').forEach(t => t.classList.remove('active'));
                    this.classList.add('active');
                    currentSectorType = this.dataset.type;
                    
                    // Update header text
                    if (currentSectorType === 'bullish') {
                        scoreHeader.textContent = 'Bullish Score';
                    } else {
                        scoreHeader.textContent = 'Bearish Score';
                    }
                    
                    renderSectorLeaderboard();
                });
            });

            // Tab navigation
            document.querySelectorAll('.nav-tab').forEach(tab => {
                tab.addEventListener('click', function() {
                    document.querySelectorAll('.nav-tab').forEach(t => t.classList.remove('active'));
                    document.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));
                    this.classList.add('active');
                    document.getElementById(this.dataset.tab + '-tab').classList.add('active');
                });
            });

            // NEW: Threshold filter button event listeners
            document.querySelectorAll('.threshold-filter-btn').forEach(btn => {
                btn.addEventListener('click', function() {
                    console.log(`🔍 Threshold filter changed to: ${this.dataset.threshold}`);
                    document.querySelectorAll('.threshold-filter-btn').forEach(b => b.classList.remove('active'));
                    this.classList.add('active');
                    currentThresholdFilter = this.dataset.threshold;
                    applyFiltersAndSort();
                });
            });

            function connectWebSocket() {
                try {
                    console.log('🔄 Connecting to WebSocket...');
                    status.textContent = "🔄 Connecting to WebSocket...";
                    ws = new WebSocket(`ws://${window.location.host}/ws`);
                    
                    ws.onopen = () => {
                        console.log('✅ WebSocket connected successfully');
                        reconnectAttempts = 0;
                        status.textContent = "✅ Connected - Receiving data...";
                        status.style.color = "#00ff00";
                        connectionStatus.textContent = "Connected";
                        connectionStatus.className = "connection-good";
                        lastMessageTime = Date.now();
                        
                        clearInterval(pingInterval);
                        pingInterval = setInterval(sendPing, 15000);
                    };

                    ws.onclose = (event) => {
                        console.log(`❌ WebSocket disconnected: ${event.code} - ${event.reason}`);
                        status.textContent = `❌ Disconnected (${event.code}) - Reconnecting...`;
                        status.style.color = "#ff4444";
                        connectionStatus.textContent = "Disconnected";
                        connectionStatus.className = "connection-bad";
                        clearInterval(pingInterval);
                        
                        if (reconnectAttempts < maxReconnectAttempts) {
                            setTimeout(() => {
                                reconnectAttempts++;
                                console.log(`🔄 Reconnection attempt ${reconnectAttempts}/${maxReconnectAttempts}`);
                                connectWebSocket();
                            }, 2000);
                        } else {
                            console.error('❌ Max reconnection attempts reached');
                            status.textContent = "❌ Failed to reconnect - please refresh the page";
                        }
                    };

                    ws.onerror = (error) => {
                        console.error('❌ WebSocket error:', error);
                        connectionStatus.textContent = "Error";
                        connectionStatus.className = "connection-bad";
                    };

                    ws.onmessage = (event) => {
                        try {
                            console.log('📨 WebSocket message received:', event.data);
                            lastMessageTime = Date.now();
                            const message = JSON.parse(event.data);
                            
                            if (message.type === 'connected') {
                                console.log('✅ WebSocket connected successfully');
                                status.textContent = "✅ Connected - Receiving data...";
                            }
                            else if (message.type === 'ping') {
                                console.log('🏓 Received ping, sending pong');
                                ws.send('pong');
                            }
                            else if (message.type === 'pong') {
                                console.log('🏓 Received pong');
                                lastPing.textContent = 'Just now';
                            }
                            else if (message.type === 'full_leaderboard') {
                                console.log(`📊 Received full leaderboard with ${message.data.length} symbols`);
                                symbolData.clear();
                                stockData.clear();
                                message.data.forEach(updateLeaderboard);
                                status.textContent = "✅ Full leaderboard loaded";
                                applyFiltersAndSort(); // Make sure to render after loading
                            }
                            else if (message.type === 'sector_leaderboard') {
                                console.log(`🏢 Received sector leaderboard: ${message.bullish.length} bullish, ${message.bearish.length} bearish`);
                                updateSectorLeaderboard(message.bullish, message.bearish);
                            }
                            else {
                                // Handle individual symbol updates
                                console.log(`📈 Received symbol update: ${message.symbol} = ${message.score}, reason: ${message.reason}`);
                                updateLeaderboard(message);
                                totalUpdates++;
                                updateCount.textContent = totalUpdates;
                                applyFiltersAndSort(); // Re-render after each update
                            }
                            
                            timestamp.textContent = `Last Updated: ${new Date().toLocaleTimeString()}`;
                            
                            const nonZero = Array.from(symbolData.values()).filter(s => s.score !== 0).length;
                            nonZeroCount.textContent = nonZero;
                            
                            document.getElementById('noData')?.remove();
                            symbolCount.textContent = symbolData.size;
                            
                        } catch (error) {
                            console.error('❌ Error processing message:', error, event.data);
                        }
                    };
                    
                } catch (error) {
                    console.error('❌ WebSocket connection error:', error);
                    status.textContent = "❌ Connection failed - check console";
                }
            }

            function updateSectorLeaderboard(bullishSectors, bearishSectors) {
                console.log(`🏢 Updating sector leaderboard: ${bullishSectors.length} bullish, ${bearishSectors.length} bearish`);
                bullishSectorData.clear();
                bearishSectorData.clear();
                
                bullishSectors.forEach(sector => {
                    bullishSectorData.set(sector.sector, sector);
                });
                
                bearishSectors.forEach(sector => {
                    bearishSectorData.set(sector.sector, sector);
                });
                
                renderSectorLeaderboard();
            }

            function renderSectorLeaderboard() {
                console.log(`🏢 Rendering sector leaderboard for ${currentSectorType} sectors`);
                sectorLeaderboardBody.innerHTML = '';
                
                const currentSectorData = currentSectorType === 'bullish' ? bullishSectorData : bearishSectorData;
                
                if (currentSectorData.size === 0) {
                    const row = document.createElement('tr');
                    row.id = 'noSectorData';
                    row.innerHTML = `<td colspan="6" style="text-align: center; color: #888;">No ${currentSectorType} sector data available</td>`;
                    sectorLeaderboardBody.appendChild(row);
                    return;
                }
                
                // Filter sectors based on selection
                const filteredSectors = Array.from(currentSectorData.entries())
                    .filter(([sectorName, data]) => selectedSectors.has(sectorName))
                    .sort((a, b) => b[1].total_score - a[1].total_score);
                
                if (filteredSectors.length === 0) {
                    const row = document.createElement('tr');
                    row.id = 'noSectorData';
                    row.innerHTML = `<td colspan="6" style="text-align: center; color: #888;">No ${currentSectorType} sectors match current filter</td>`;
                    sectorLeaderboardBody.appendChild(row);
                    return;
                }
                
                filteredSectors.forEach(([sectorName, data], index) => {
                    const row = document.createElement('tr');
                    
                    // Determine trend based on sector type
                    let trend = "Neutral";
                    let trendClass = "sector-neutral";
                    
                    if (currentSectorType === 'bullish') {
                        if (data.total_score > 50) {
                            trend = "Very Bullish";
                            trendClass = "sector-bullish";
                        } else if (data.total_score > 20) {
                            trend = "Bullish";
                            trendClass = "sector-bullish";
                        } else if (data.total_score > 5) {
                            trend = "Mildly Bullish";
                            trendClass = "sector-bullish";
                        }
                    } else {
                        if (data.total_score > 50) {
                            trend = "Very Bearish";
                            trendClass = "sector-bearish";
                        } else if (data.total_score > 20) {
                            trend = "Bearish";
                            trendClass = "sector-bearish";
                        } else if (data.total_score > 5) {
                            trend = "Mildly Bearish";
                            trendClass = "sector-bearish";
                        }
                    }
                    
                    // Create stocks list with live scores - PRIORITIZE RECENT ACTIVITY
                    const stocksList = document.createElement('div');
                    stocksList.className = 'sector-stocks';
                    
                    const allStocks = """ + json.dumps(SECTOR_MAPPING) + """[sectorName] || [];
                    
                    // Create array of stocks with their current scores and recent activity
                    const stocksWithData = allStocks.map(stock => {
                        const callSymbol = stock + '_call';
                        const putSymbol = stock + '_put';
                        const callScore = stockData.get(callSymbol) || 0;
                        const putScore = stockData.get(putSymbol) || 0;
                        
                        let displayScore = 0;
                        if (currentSectorType === 'bullish') {
                            displayScore = callScore > 0 ? callScore : 0;
                        } else {
                            displayScore = putScore < 0 ? Math.abs(putScore) : 0;
                        }
                        
                        // Check for recent activity
                        const hasRecentActivity = recentActivity.has(stock);
                        const activityData = hasRecentActivity ? recentActivity.get(stock) : null;
                        const isRecentlyActive = hasRecentActivity && (Date.now() - activityData.timestamp < 10000); // 10 seconds
                        
                        return {
                            name: stock,
                            score: displayScore,
                            hasRecentActivity: isRecentlyActive,
                            activityTimestamp: hasRecentActivity ? activityData.timestamp : 0,
                            activityChange: hasRecentActivity ? activityData.change : 0
                        };
                    });
                    
                    // Sort stocks: recently active first, then by score (highest to lowest)
                    stocksWithData.sort((a, b) => {
                        // First priority: recent activity (most recent first)
                        if (a.hasRecentActivity && !b.hasRecentActivity) return -1;
                        if (!a.hasRecentActivity && b.hasRecentActivity) return 1;
                        if (a.hasRecentActivity && b.hasRecentActivity) {
                            // Both have recent activity, show most recent first
                            return b.activityTimestamp - a.activityTimestamp;
                        }
                        
                        // Second priority: score (highest first)
                        return b.score - a.score;
                    });
                    
                    // Create sorted stock items with highlighting for recent activity
                    stocksWithData.forEach(stock => {
                        const stockItem = document.createElement('div');
                        stockItem.className = 'stock-item';
                        
                        if (stock.hasRecentActivity) {
                            stockItem.classList.add('recent-activity');
                        }
                        
                        const scoreClass = currentSectorType === 'bullish' ? 'stock-score' : 'stock-score-bearish';
                        
                        let activityIndicator = '';
                        if (stock.hasRecentActivity) {
                            const changeSymbol = stock.activityChange > 0 ? '↗' : '↘';
                            activityIndicator = ` <span style="color: #ffaa00; font-weight: bold;">${changeSymbol}</span>`;
                        }
                        
                        stockItem.innerHTML = `
                            <span>${stock.name}${activityIndicator}</span>
                            <span class="${scoreClass}">${stock.score > 0 ? '+' + stock.score : stock.score}</span>
                        `;
                        stocksList.appendChild(stockItem);
                    });
                    
                    const scoreClass = currentSectorType === 'bullish' ? 'positive' : 'negative';
                    
                    row.innerHTML = `
                        <td>${index + 1}</td>
                        <td style="font-weight: bold; color: #66ccff;">${sectorName}</td>
                        <td class="${scoreClass}">${data.total_score.toFixed(1)}</td>
                        <td>${data.stock_count}</td>
                        <td class="${trendClass}">${trend}</td>
                        <td></td>
                    `;
                    
                    // Append sorted stocks list to the last cell
                    row.cells[5].appendChild(stocksList);
                    
                    sectorLeaderboardBody.appendChild(row);
                });
                
                document.getElementById('noSectorData')?.remove();
            }

            function sendPing() {
                if (ws && ws.readyState === WebSocket.OPEN) {
                    const timeSinceLastMessage = Date.now() - lastMessageTime;
                    if (timeSinceLastMessage > 30000) {
                        console.log('🏓 Sending ping to server');
                        try {
                            ws.send('ping');
                        } catch (error) {
                            console.error('❌ Ping send error:', error);
                        }
                    }
                    
                    const secondsAgo = Math.round((Date.now() - lastMessageTime) / 1000);
                    if (secondsAgo > 30) {
                        connectionStatus.textContent = "Lagging";
                        connectionStatus.className = "connection-warning";
                    }
                }
            }

            function updateLeaderboard(data) {
                console.log(`📈 Updating leaderboard for ${data.symbol}: ${data.score}, reason: ${data.reason}`);
                const symbol = data.symbol;
                const symbolParts = symbol.split('_');
                const symbolName = symbolParts.slice(0, -1).join('_');
                const type = symbolParts[symbolParts.length - 1];
                
                const previousScore = symbolData.get(symbol)?.score || 0;
                const scoreChanged = previousScore !== data.score;
                
                symbolData.set(symbol, {
                    ...data,
                    symbolName: symbolName,
                    type: type,
                    lastUpdate: Date.now()
                });
                
                // Store stock score for sector display
                stockData.set(symbol, data.score);
                
                // Track recent activity for sector display
                if (scoreChanged && data.score !== 0) {
                    const stockName = symbolName;
                    const scoreChange = data.score - previousScore;
                    
                    recentActivity.set(stockName, {
                        timestamp: Date.now(),
                        change: scoreChange
                    });
                    
                    // Remove old activities after 10 seconds
                    setTimeout(() => {
                        if (recentActivity.has(stockName)) {
                            const activity = recentActivity.get(stockName);
                            if (Date.now() - activity.timestamp > 10000) {
                                recentActivity.delete(stockName);
                                // Re-render to remove highlighting
                                renderSectorLeaderboard();
                            }
                        }
                    }, 10000);
                    
                    // Re-render sector leaderboard to show updated order
                    renderSectorLeaderboard();
                }
            }

            function applyFiltersAndSort() {
                console.log(`🔍 Applying filters: ${currentFilter}, sort: ${currentSort}, threshold: ${currentThresholdFilter}`);
                leaderboardBody.innerHTML = '';
                
                let filteredSymbols = Array.from(symbolData.entries());
                
                // Apply type filter
                if (currentFilter !== 'ALL') {
                    filteredSymbols = filteredSymbols.filter(([symbol, data]) => 
                        data.type.toUpperCase() === currentFilter
                    );
                }
                
                // NEW: Apply threshold filter
                if (currentThresholdFilter !== 'ALL') {
                    filteredSymbols = filteredSymbols.filter(([symbol, data]) => {
                        if (!data.threshold_counts) return false;
                        
                        const counts = data.threshold_counts;
                        const moderate = counts.moderate || 0;
                        const high = counts.high || 0;
                        const low_vol = counts.low_vol || 0;
                        const total = moderate + high + low_vol;
                        
                        if (total === 0) return false;
                        
                        switch (currentThresholdFilter) {
                            case 'MODERATE':
                                return moderate > high && moderate > low_vol;
                            case 'HIGH':
                                return high > moderate && high > low_vol;
                            case 'LOW_VOL':
                                return low_vol > moderate && low_vol > high;
                            case 'MIXED':
                                // No clear dominant threshold
                                const maxCount = Math.max(moderate, high, low_vol);
                                const dominantCounts = [moderate, high, low_vol].filter(count => count === maxCount);
                                return dominantCounts.length > 1 || (maxCount / total < 0.6); // Mixed if no clear majority
                            default:
                                return true;
                        }
                    });
                }
                
                filteredSymbols.sort((a, b) => {
                    const scoreA = a[1].score;
                    const scoreB = b[1].score;
                    
                    if (currentSort === 'desc') {
                        return Math.abs(scoreB) - Math.abs(scoreA);
                    } else {
                        return Math.abs(scoreA) - Math.abs(scoreB);
                    }
                });
                
                if (filteredSymbols.length === 0) {
                    const row = document.createElement('tr');
                    row.id = 'noData';
                    row.innerHTML = `<td colspan="8" style="text-align: center; color: #888;">No data matching current filters</td>`;
                    leaderboardBody.appendChild(row);
                    return;
                }
                
                filteredSymbols.forEach(([symbol, data], index) => {
                    const row = document.createElement('tr');
                    row.id = `row-${symbol}`;
                    
                    const breakdownText = Object.entries(data.breakdown)
                        .map(([k, v]) => `${k}:${v}`)
                        .join(' ');
                    
                    const timeSinceUpdate = Math.round((Date.now() - data.lastUpdate) / 1000);
                    
                    // Determine reason class
                    let reasonClass = '';
                    let reasonText = data.reason || 'No activity';
                    if (data.reason === 'moderate') {
                        reasonClass = 'reason-moderate';
                        reasonText = '🟡 Moderate';
                    } else if (data.reason === 'high') {
                        reasonClass = 'reason-high';
                        reasonText = '🟢 High';
                    } else if (data.reason === 'low_vol') {
                        reasonClass = 'reason-low_vol';
                        reasonText = '🔴 Low Vol';
                    }
                    
                    // NEW: Enhanced threshold counts display with dominance indicator
                    let thresholdCountsHtml = '';
                    if (data.threshold_counts) {
                        const counts = data.threshold_counts;
                        const total = (counts.moderate || 0) + (counts.high || 0) + (counts.low_vol || 0);
                        
                        // Determine dominant threshold
                        let dominantThreshold = 'MIXED';
                        if (total > 0) {
                            const maxCount = Math.max(counts.moderate || 0, counts.high || 0, counts.low_vol || 0);
                            if ((counts.moderate || 0) === maxCount && maxCount > (counts.high || 0) && maxCount > (counts.low_vol || 0)) {
                                dominantThreshold = 'MODERATE';
                            } else if ((counts.high || 0) === maxCount && maxCount > (counts.moderate || 0) && maxCount > (counts.low_vol || 0)) {
                                dominantThreshold = 'HIGH';
                            } else if ((counts.low_vol || 0) === maxCount && maxCount > (counts.moderate || 0) && maxCount > (counts.high || 0)) {
                                dominantThreshold = 'LOW_VOL';
                            }
                        }
                        
                        // Add dominance indicator
                        let dominanceIndicator = '';
                        if (dominantThreshold !== 'MIXED') {
                            dominanceIndicator = `<div style="font-size: 10px; color: #ccc; margin-top: 2px;">Dominant: ${dominantThreshold}</div>`;
                        }
                        
                        thresholdCountsHtml = `
                            <div class="threshold-counts">
                                <span class="threshold-moderate">🟡 ${counts.moderate || 0}</span>
                                <span class="threshold-high">🟢 ${counts.high || 0}</span>
                                <span class="threshold-low_vol">🔴 ${counts.low_vol || 0}</span>
                                ${dominanceIndicator}
                            </div>
                        `;
                    }
                    
                    row.innerHTML = `
                        <td>${index + 1}</td>
                        <td class="symbol">${data.symbolName}</td>
                        <td class="type-${data.type}">${data.type.toUpperCase()}</td>
                        <td class="${data.score >= 0 ? 'positive' : 'negative'}">${data.score}</td>
                        <td class="${reasonClass}">${reasonText}</td>
                        <td>${thresholdCountsHtml}</td>
                        <td class="breakdown">${breakdownText}</td>
                        <td style="color: ${timeSinceUpdate > 10 ? '#ff4444' : '#888'}">${timeSinceUpdate}s</td>
                    `;
                    
                    leaderboardBody.appendChild(row);
                });
            }

            // Setup filter and sort buttons
            document.querySelectorAll('.filter-btn').forEach(btn => {
                btn.addEventListener('click', function() {
                    console.log(`🔍 Filter changed to: ${this.dataset.type}`);
                    document.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
                    this.classList.add('active');
                    currentFilter = this.dataset.type;
                    applyFiltersAndSort();
                });
            });

            document.querySelectorAll('.sort-btn').forEach(btn => {
                btn.addEventListener('click', function() {
                    console.log(`🔍 Sort changed to: ${this.dataset.sort}`);
                    document.querySelectorAll('.sort-btn').forEach(b => b.classList.remove('active'));
                    this.classList.add('active');
                    currentSort = this.dataset.sort;
                    applyFiltersAndSort();
                });
            });

            // Initialize sector filters and start connection
            console.log('🚀 Initializing dashboard...');
            initializeSectorFilters();
            connectWebSocket();

            // Reconnect if page becomes visible again
            document.addEventListener('visibilitychange', () => {
                if (!document.hidden && (!ws || ws.readyState !== WebSocket.OPEN)) {
                    console.log('🔍 Page became visible, reconnecting WebSocket');
                    connectWebSocket();
                }
            });
        </script>
    </body>
    </html>
    """)

if __name__ == "__main__":
    import uvicorn
    print("🚀 RELIABLE Live Market Dashboard with Multi-Threshold Scoring starting...")
    print("📊 Stock Leaderboard: http://localhost:5079")
    print("🏢 Sector Analysis: http://localhost:5079")
    print("🎯 THREE SCORING THRESHOLDS:")
    print("   🟡 Moderate: vol=2, price=0.5%")
    print("   🟢 High: vol=5, price=1%") 
    print("   🔴 Low Vol: vol=2, price=100%")
    print("🔍 NEW: Threshold-based filtering added!")
    print("   - Filter by 🟡 Moderate, 🟢 High, 🔴 Low Vol, or Mixed contributions")
    print("   - See dominant threshold for each stock")
    uvicorn.run(app, host="0.0.0.0", port=5079, log_level="info")