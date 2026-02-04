
import asyncio
import logging
import websockets
from datetime import datetime
from ocpp.routing import on
from ocpp.v16 import ChargePoint as cp
from ocpp.v16 import call_result
from ocpp.v16.enums import Action, RegistrationStatus, AuthorizationStatus

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('CentralSystem')

# Lưu trữ dữ liệu phiên sạc
charging_sessions = {}

class ChargePointHandler(cp):
    @on('BootNotification')
    async def on_boot_notification(self, charge_point_vendor, charge_point_model, **kwargs):
        logger.info("="*60)
        logger.info("BOOT NOTIFICATION RECEIVED")
        logger.info(f"   Vendor: {charge_point_vendor}")
        logger.info(f"   Model: {charge_point_model}")
        if kwargs:
            logger.info(f"   Serial: {kwargs.get('charge_point_serial_number', 'N/A')}")
            logger.info(f"   Firmware: {kwargs.get('firmware_version', 'N/A')}")
        logger.info("="*60)
        return call_result.BootNotification(
            current_time=datetime.utcnow().isoformat(),
            interval=10,
            status=RegistrationStatus.accepted
        )

    @on('Heartbeat')
    async def on_heartbeat(self):
        logger.info("Heartbeat received")
        return call_result.Heartbeat(
            current_time=datetime.utcnow().isoformat()
        )

    @on('Authorize')
    async def on_authorize(self, id_tag):
        logger.info(f"Authorize request - RFID Tag: {id_tag} -> ACCEPTED")
        return call_result.Authorize(
            id_tag_info={
                "status": AuthorizationStatus.accepted
            }
        )

    @on('StartTransaction')
    async def on_start_transaction(self, connector_id, id_tag, meter_start, timestamp):
        transaction_id = int(datetime.utcnow().timestamp())
        
        # Lưu thông tin phiên sạc
        charging_sessions[transaction_id] = {
            'connector_id': connector_id,
            'id_tag': id_tag,
            'meter_start': meter_start,
            'start_time': timestamp
        }
        
        logger.info("="*60)
        logger.info("START TRANSACTION")
        logger.info(f"   Transaction ID: {transaction_id}")
        logger.info(f"   Connector: {connector_id}")
        logger.info(f"   RFID Tag: {id_tag}")
        logger.info(f"   Meter Start: {meter_start} Wh")
        logger.info("="*60)
        
        return call_result.StartTransaction(
            transaction_id=transaction_id,
            id_tag_info={
                "status": AuthorizationStatus.accepted
            }
        )

    @on('MeterValues')
    async def on_meter_values(self, connector_id, transaction_id, meter_value=None, **kwargs):
        logger.info("-"*50)
        logger.info(f"METER VALUES - TxId: {transaction_id}")
        
        if meter_value:
            for mv in meter_value:
                timestamp = mv.get('timestamp', 'N/A')
                logger.info(f"   Timestamp: {timestamp}")
                
                sampled_values = mv.get('sampled_value', [])
                for sv in sampled_values:
                    measurand = sv.get('measurand', 'Unknown')
                    value = sv.get('value', '0')
                    unit = sv.get('unit', '')
                    
                    # Format đẹp cho từng loại đo lường
                    if measurand == 'Energy.Active.Import.Register':
                        logger.info(f"   Energy:     {value} {unit}")
                    elif measurand == 'Power.Active.Import':
                        logger.info(f"   Power:      {value} {unit}")
                    elif measurand == 'Voltage':
                        logger.info(f"   Voltage:    {value} {unit}")
                    elif measurand == 'Current.Import':
                        logger.info(f"   Current:    {value} {unit}")
                    elif measurand == 'Temperature':
                        logger.info(f"   Temp:       {value} {unit}")
                    elif measurand == 'SoC':
                        logger.info(f"   SoC:        {value}%")
                    else:
                        logger.info(f"   {measurand}: {value} {unit}")
        
        logger.info("-"*50)
        return call_result.MeterValues()

    @on('StopTransaction')
    async def on_stop_transaction(self, meter_stop, timestamp, transaction_id, **kwargs):
        session = charging_sessions.get(transaction_id, {})
        meter_start = session.get('meter_start', 0)
        energy_delivered = meter_stop - meter_start
        
        logger.info("="*60)
        logger.info("STOP TRANSACTION")
        logger.info(f"   Transaction ID: {transaction_id}")
        logger.info(f"   Meter Stop: {meter_stop} Wh")
        logger.info(f"   Energy Delivered: {energy_delivered} Wh ({energy_delivered/1000:.2f} kWh)")
        logger.info(f"   Reason: {kwargs.get('reason', 'N/A')}")
        logger.info("="*60)
        
        # Xóa phiên sạc
        if transaction_id in charging_sessions:
            del charging_sessions[transaction_id]
        
        return call_result.StopTransaction(
            id_tag_info={
                "status": AuthorizationStatus.accepted
            }
        )

    @on('StatusNotification')
    async def on_status_notification(self, connector_id, error_code, status, **kwargs):
        logger.info(f"StatusNotification: Connector {connector_id} -> {status}")
        return call_result.StatusNotification()

    @on('DataTransfer')
    async def on_data_transfer(self, vendor_id, message_id=None, data=None, **kwargs):
        logger.info(f"DataTransfer from vendor {vendor_id}: {message_id} - {data}")
        return call_result.DataTransfer(status="Accepted")

async def on_connect(websocket):
    """
    Handler cho mỗi kết nối WebSocket mới.
    Hỗ trợ cả websockets cũ và mới (>=14.0)
    """
    # Lấy path từ request (websockets >= 14.0)
    try:
        # Websockets >= 14.0: path nằm trong request object
        path = websocket.request.path
    except AttributeError:
        try:
            # Websockets < 14.0: path là attribute trực tiếp
            path = websocket.path
        except AttributeError:
            path = '/CP_DEFAULT'
            logger.warning("Could not determine path, using default")

    # Lấy subprotocol đã được negotiate
    try:
        subprotocol = websocket.subprotocol
    except AttributeError:
        subprotocol = None

    try:
        # Kiểm tra subprotocol (đã được negotiate bởi server)
        if subprotocol == 'ocpp1.6':
            charge_point_id = path.strip('/')
            logger.info(f"✅ Client connected: {charge_point_id} (protocol: {subprotocol})")
            cp_server = ChargePointHandler(charge_point_id, websocket)
            await cp_server.start()
        else:
            logger.warning(f"Client connected but wrong protocol: {subprotocol}")
            await websocket.close()
    except websockets.exceptions.ConnectionClosed:
        logger.info(f"Client disconnected: {path}")

async def main():
    server = await websockets.serve(
        on_connect,
        'localhost',
        9002,
        subprotocols=['ocpp1.6']
    )
    logger.info("Central System Started. Listening on ws://localhost:9002")
    await server.wait_closed()

if __name__ == '__main__':
    asyncio.run(main())
