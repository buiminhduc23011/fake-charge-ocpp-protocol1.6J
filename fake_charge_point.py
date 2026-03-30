import asyncio
import logging
import time
from datetime import datetime

import websockets
from ocpp.v16 import ChargePoint as cp
from ocpp.v16 import call
from ocpp.v16 import call_result
from ocpp.routing import on
from ocpp.v16.enums import (
    Action, 
    RegistrationStatus, 
    AuthorizationStatus,
    ChargePointStatus,
    ChargePointErrorCode,
    TriggerMessageStatus
)

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('FakeChargePoint')

class FakeChargePoint(cp):
    
    # ============ HANDLERS FOR INCOMING MESSAGES FROM CENTRAL SYSTEM ============
    
    @on('TriggerMessage')
    async def on_trigger_message(self, requested_message, connector_id=None):
        """
        Handle TriggerMessage from Central System
        Central System requests specific message to be sent
        """
        logger.info(f"TriggerMessage received: {requested_message}, connector_id: {connector_id}")
        
        # Respond that we accept the trigger
        # Then send the requested message
        if requested_message == "BootNotification":
            asyncio.create_task(self.send_boot_notification())
            return call_result.TriggerMessage(status=TriggerMessageStatus.accepted)
        elif requested_message == "Heartbeat":
            asyncio.create_task(self.send_heartbeat())
            return call_result.TriggerMessage(status=TriggerMessageStatus.accepted)
        elif requested_message == "StatusNotification":
            asyncio.create_task(self.send_status_notification(
                connector_id=connector_id or 1,
                status=ChargePointStatus.available
            ))
            return call_result.TriggerMessage(status=TriggerMessageStatus.accepted)
        elif requested_message == "MeterValues":
            return call_result.TriggerMessage(status=TriggerMessageStatus.accepted)
        else:
            logger.warning(f"TriggerMessage not implemented: {requested_message}")
            return call_result.TriggerMessage(status=TriggerMessageStatus.not_implemented)

    @on('GetConfiguration')
    async def on_get_configuration(self, key=None):
        """Handle GetConfiguration from Central System"""
        logger.info(f"GetConfiguration received, keys: {key}")
        # Return some basic configuration
        config_values = [
            {"key": "HeartbeatInterval", "readonly": False, "value": "60"},
            {"key": "ConnectionTimeOut", "readonly": False, "value": "30"},
            {"key": "MeterValueSampleInterval", "readonly": False, "value": "60"},
        ]
        return call_result.GetConfiguration(configuration_key=config_values, unknown_key=[])

    @on('ChangeConfiguration')
    async def on_change_configuration(self, key, value):
        """Handle ChangeConfiguration from Central System"""
        logger.info(f"ChangeConfiguration: {key} = {value}")
        return call_result.ChangeConfiguration(status="Accepted")

    @on('RemoteStartTransaction')
    async def on_remote_start_transaction(self, id_tag, connector_id=None, charging_profile=None):
        """Handle RemoteStartTransaction from Central System"""
        logger.info(f"RemoteStartTransaction: tag={id_tag}, connector={connector_id}")
        return call_result.RemoteStartTransaction(status="Accepted")

    @on('RemoteStopTransaction')
    async def on_remote_stop_transaction(self, transaction_id):
        """Handle RemoteStopTransaction from Central System"""
        logger.info(f"RemoteStopTransaction: transaction_id={transaction_id}")
        return call_result.RemoteStopTransaction(status="Accepted")

    @on('Reset')
    async def on_reset(self, type):
        """Handle Reset from Central System"""
        logger.info(f"Reset requested: {type}")
        return call_result.Reset(status="Accepted")

    # ============ OUTGOING MESSAGES TO CENTRAL SYSTEM ============

    async def send_boot_notification(self):
        """
        BootNotification - Gửi khi trạm sạc khởi động hoặc kết nối lại
        OCPP 1.6J Section 4.1
        """
        request = call.BootNotification(
            # Required fields
            charge_point_vendor="FakeChargerCorp",
            charge_point_model="SuperFast-1.0",
            # Optional fields - thêm thông tin chi tiết về trạm sạc
            charge_point_serial_number="CP001-2024-VN",
            charge_box_serial_number="CB001-2024",
            firmware_version="1.2.3",
            iccid="8984012345678901234",  # SIM card ID
            imsi="452010123456789",        # Mobile subscriber ID
            meter_type="AC_SINGLE_PHASE",
            meter_serial_number="MTR-001-2024"
        )
        response = await self.call(request)
        if response.status == RegistrationStatus.accepted:
            logger.info(f"BootNotification ACCEPTED. Heartbeat interval: {response.interval}s")
            return True, response.interval
        else:
            logger.warning(f"BootNotification REJECTED: {response.status}")
            return False, 0

    async def send_heartbeat(self):
        request = call.Heartbeat()
        response = await self.call(request)
        logger.info(f"Heartbeat sent. Server time: {response.current_time}")

    async def send_authorize(self, id_tag):
        request = call.Authorize(id_tag=id_tag)
        response = await self.call(request)
        if response.id_tag_info['status'] == AuthorizationStatus.accepted:
            logger.info(f"Authorize ACCEPTED for tag {id_tag}")
            return True
        else:
            logger.warning(f"Authorize FAILED: {response.id_tag_info['status']}")
            return False

    async def send_start_transaction(self, id_tag, meter_start, connector_id=0):
        request = call.StartTransaction(
            connector_id=connector_id,
            id_tag=id_tag,
            meter_start=meter_start,
            timestamp=datetime.utcnow().isoformat()
        )
        response = await self.call(request)
        logger.info(f"StartTransaction ID: {response.transaction_id} | Status: {response.id_tag_info['status']}")
        return response.transaction_id

    async def send_meter_values(self, transaction_id, current_energy_wh, voltage=230, current_a=16, power_w=3680, soc=None):
        """
        MeterValues - Gửi dữ liệu đo lường định kỳ
        OCPP 1.6J Section 4.8
        """
        sampled_values = [
            # Energy - Tổng năng lượng tiêu thụ (Wh)
            {
                "value": str(current_energy_wh), 
                "context": "Sample.Periodic", 
                "format": "Raw", 
                "measurand": "Energy.Active.Import.Register", 
                "location": "Outlet", 
                "unit": "Wh"
            },
            # Power - Công suất hiện tại (W)
            {
                "value": str(power_w),
                "context": "Sample.Periodic",
                "format": "Raw",
                "measurand": "Power.Active.Import",
                "location": "Outlet",
                "unit": "W"
            },
            # Voltage - Điện áp (V)
            {
                "value": str(voltage),
                "context": "Sample.Periodic",
                "format": "Raw",
                "measurand": "Voltage",
                "location": "Outlet",
                "unit": "V"
            },
            # Current - Dòng điện (A)
            {
                "value": str(current_a),
                "context": "Sample.Periodic",
                "format": "Raw",
                "measurand": "Current.Import",
                "location": "Outlet",
                "unit": "A"
            },
            # Temperature - Nhiệt độ connector (độ C)
            {
                "value": "35",
                "context": "Sample.Periodic",
                "format": "Raw",
                "measurand": "Temperature",
                "location": "Outlet",
                "unit": "Celsius"
            }
        ]
        
        # Thêm SoC nếu xe điện hỗ trợ (cho DC charging)
        if soc is not None:
            sampled_values.append({
                "value": str(soc),
                "context": "Sample.Periodic",
                "format": "Raw",
                "measurand": "SoC",
                "location": "EV",
                "unit": "Percent"
            })
        
        meter_value = {
            "timestamp": datetime.utcnow().isoformat(),
            "sampledValue": sampled_values
        }
        
        request = call.MeterValues(
            connector_id=0,
            transaction_id=transaction_id,
            meter_value=[meter_value]
        )
        try:
            await asyncio.wait_for(self.call(request), timeout=5.0)
            logger.info(f"MeterValues: {current_energy_wh}Wh | {power_w}W | {voltage}V | {current_a}A")
        except asyncio.TimeoutError:
            logger.warning(f"MeterValues sent (no response): {current_energy_wh}Wh")
        except Exception as e:
            logger.warning(f"MeterValues error: {e}")

    async def send_stop_transaction(self, transaction_id, meter_stop, id_tag):
        request = call.StopTransaction(
            meter_stop=meter_stop,
            timestamp=datetime.utcnow().isoformat(),
            transaction_id=transaction_id,
            id_tag=id_tag,
            reason="Local"
        )
        try:
            await asyncio.wait_for(self.call(request), timeout=5.0)
            logger.info(f"StopTransaction sent. Final Meter: {meter_stop} Wh")
        except asyncio.TimeoutError:
            logger.warning(f"StopTransaction sent (no response). Final Meter: {meter_stop} Wh")
        except Exception as e:
            logger.warning(f"StopTransaction error: {e}")

    async def send_status_notification(self, connector_id, status, error_code=ChargePointErrorCode.no_error, info=None, vendor_id=None, vendor_error_code=None):
        """
        StatusNotification - Báo trạng thái connector
        OCPP 1.6J Section 4.9
        """
        request = call.StatusNotification(
            connector_id=connector_id,
            error_code=error_code,
            status=status,
            timestamp=datetime.utcnow().isoformat(),
            info=info,  # Thông tin bổ sung (max 50 chars)
            vendor_id=vendor_id,  # Vendor ID nếu có lỗi vendor-specific
            vendor_error_code=vendor_error_code  # Mã lỗi vendor
        )
        try:
            await asyncio.wait_for(self.call(request), timeout=5.0)
            logger.info(f"StatusNotification: Connector {connector_id} -> {status}")
        except asyncio.TimeoutError:
            logger.warning(f"StatusNotification: Connector {connector_id} -> {status} (no response)")
        except Exception as e:
            logger.warning(f"StatusNotification error: {e}")

    async def send_data_transfer(self, vendor_id, message_id=None, data=None):
        """
        DataTransfer - Gửi dữ liệu vendor-specific
        OCPP 1.6J Section 4.3
        """
        request = call.DataTransfer(
            vendor_id=vendor_id,
            message_id=message_id,
            data=data
        )
        response = await self.call(request)
        logger.info(f"DataTransfer sent. Status: {response.status}")
        return response


async def run_charge_point_session(cms_url, charge_point_id, id_tag, heartbeat_interval, meter_interval, charging_power_wh, num_charging_updates):
    """
    Thực hiện kết nối đến Central System.
    Raise exception nếu mất kết nối để retry.
    """
    logger.info(f"Connecting to Central System: {cms_url}")
    
    async with websockets.connect(cms_url, subprotocols=['ocpp1.6']) as ws:
        cp_sim = FakeChargePoint(charge_point_id, ws)
        
        # Start listening for messages in the background
        listen_task = asyncio.create_task(cp_sim.start())

        # 1. Boot Notification
        logger.info("Sending BootNotification...")
        boot_accepted, server_heartbeat_interval = await cp_sim.send_boot_notification()
        
        if not boot_accepted:
            logger.warning("BootNotification rejected, will retry connection...")
            raise ConnectionError("BootNotification rejected")
        
        # Sử dụng interval từ server nếu có
        if server_heartbeat_interval > 0:
            heartbeat_interval = server_heartbeat_interval
            logger.info(f"Using server heartbeat interval: {heartbeat_interval}s")
        
        # 2. Initial Status - Connector Available
        await cp_sim.send_status_notification(
            connector_id=0, 
            status=ChargePointStatus.available,
            info="Connector ready"
        )
        
        # 3. Start a charging session loop
        while True:
            logger.info("\n" + "="*50)
            logger.info("STARTING NEW CHARGING SESSION")
            logger.info("="*50)
            
            # Status: Preparing
            await cp_sim.send_status_notification(
                connector_id=0,
                status=ChargePointStatus.preparing
            )
            await asyncio.sleep(1)
            
            # Authorize
            logger.info(f"Authorizing RFID tag: {id_tag}")
            if await cp_sim.send_authorize(id_tag):
                
                # Start Transaction
                meter_current = 1000  # Starting at 1000 Wh
                logger.info(f"Starting transaction at {meter_current} Wh")
                transaction_id = await cp_sim.send_start_transaction(id_tag, meter_current)
                
                # Status: Charging
                await cp_sim.send_status_notification(
                    connector_id=0,
                    status=ChargePointStatus.charging
                )
                
                # Simulate Charging (Send MeterValues loop)
                logger.info(f"Simulating charging ({num_charging_updates} updates)...")
                for i in range(num_charging_updates):
                    await asyncio.sleep(meter_interval)
                    meter_current += charging_power_wh
                    # Simulate với các giá trị thực tế
                    soc = 20 + (i + 1) * 10  # SoC tăng dần từ 20%
                    await cp_sim.send_meter_values(
                        transaction_id=transaction_id,
                        current_energy_wh=meter_current,
                        voltage=230,
                        current_a=16,
                        power_w=3680,
                        soc=min(soc, 100)  # Max 100%
                    )

                # Status: Finishing
                await cp_sim.send_status_notification(
                    connector_id=0,
                    status=ChargePointStatus.finishing
                )
                await asyncio.sleep(1)
                
                # Stop Transaction
                logger.info(f"Stopping transaction at {meter_current} Wh")
                await cp_sim.send_stop_transaction(transaction_id, meter_current, id_tag)
                
                # Status: Available again
                await cp_sim.send_status_notification(
                    connector_id=0,
                    status=ChargePointStatus.available
                )
                
                logger.info("SESSION COMPLETE")
                logger.info(f"Total Energy Delivered: {meter_current - 1000} Wh")
            else:
                logger.error("Authorization failed, skipping session")
                await cp_sim.send_status_notification(
                    connector_id=0,
                    status=ChargePointStatus.available
                )
            
            # Send some Heartbeats while idle
            logger.info(f"\nIdle mode - Sending heartbeats...")
            for i in range(3):
                await asyncio.sleep(heartbeat_interval)
                await cp_sim.send_heartbeat()


async def main():
    # Configuration
    CMS_URL = "ws://192.168.100.246:9000"  # Change this to your Central System URL
    CHARGE_POINT_ID = "charger2AE0007A1GP5C00151F"  # Charge Point Identifier
    ID_TAG = "DEADBEEF"  # RFID Tag to simulate
    HEARTBEAT_INTERVAL = 10  # Seconds
    METER_INTERVAL = 2  # Seconds between meter value updates
    CHARGING_POWER_WH = 100  # Wh added per update (simulate charging speed)
    NUM_CHARGING_UPDATES = 5  # Number of meter value updates per session
    
    # Retry configuration
    INITIAL_RETRY_DELAY = 1  # Seconds
    MAX_RETRY_DELAY = 60  # Seconds (cap the exponential backoff)
    
    logger.info(f"Starting Fake Charge Point: {CHARGE_POINT_ID}")
    logger.info("Retry mode: INFINITE (will never stop)")
    
    retry_delay = INITIAL_RETRY_DELAY
    retry_count = 0
    
    # Vòng lặp retry vô hạn
    while True:
        try:
            # Reset retry delay khi kết nối thành công
            retry_delay = INITIAL_RETRY_DELAY
            retry_count = 0
            
            await run_charge_point_session(
                cms_url=CMS_URL,
                charge_point_id=CHARGE_POINT_ID,
                id_tag=ID_TAG,
                heartbeat_interval=HEARTBEAT_INTERVAL,
                meter_interval=METER_INTERVAL,
                charging_power_wh=CHARGING_POWER_WH,
                num_charging_updates=NUM_CHARGING_UPDATES
            )
            
        except websockets.exceptions.ConnectionClosedError as e:
            retry_count += 1
            logger.warning(f"Connection closed: {e}. Retry #{retry_count} in {retry_delay}s...")
            
        except websockets.exceptions.WebSocketException as e:
            retry_count += 1
            logger.warning(f"WebSocket error: {e}. Retry #{retry_count} in {retry_delay}s...")
            
        except ConnectionRefusedError as e:
            retry_count += 1
            logger.warning(f"Connection refused (server down?). Retry #{retry_count} in {retry_delay}s...")
            
        except ConnectionError as e:
            retry_count += 1
            logger.warning(f"Connection error: {e}. Retry #{retry_count} in {retry_delay}s...")
            
        except OSError as e:
            retry_count += 1
            logger.warning(f"Network error: {e}. Retry #{retry_count} in {retry_delay}s...")
            
        except Exception as e:
            retry_count += 1
            logger.error(f"Unexpected error: {e}. Retry #{retry_count} in {retry_delay}s...", exc_info=True)
        
        # Đợi trước khi retry
        await asyncio.sleep(retry_delay)
        
        # Exponential backoff với cap tối đa
        retry_delay = min(retry_delay * 2, MAX_RETRY_DELAY)
        
        logger.info(f"Attempting to reconnect... (next delay: {retry_delay}s if failed)")

if __name__ == '__main__':
    asyncio.run(main())
