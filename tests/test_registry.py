from unittest import TestCase

from omega_rooms.dispatcher import Registry
from omega_rooms.job import DomainError


class ToolStub:
    def __init__(self, name):
        self.name = name

    def execute(self, params):
        raise AssertionError("Looking up an operation must not execute it")


class RegistryTest(TestCase):
    def test_registry_get_for_registered_name_returns_matching_tool(self):
        booking = ToolStub("BookingTool")
        search = ToolStub("SearchRoomsTool")
        registry = Registry([booking, search])

        for name, tool in (("BookingTool", booking), ("SearchRoomsTool", search)):
            with self.subTest(name=name):
                result = registry.get(name)

                self.assertIs(result, tool)

    def test_registry_get_for_unknown_name_raises_domain_error(self):
        registry = Registry([ToolStub("BookingTool")])

        for name in ("missing", "bookingtool"):
            with self.subTest(name=name):
                with self.assertRaises(DomainError) as caught:
                    registry.get(name)

                self.assertEqual(caught.exception.code, "UNKNOWN_OPERATION")
                self.assertEqual(caught.exception.details[0].field, "operation")

    def test_registry_init_with_duplicate_name_raises_value_error(self):
        tools = [ToolStub("BookingTool"), ToolStub("BookingTool")]

        with self.assertRaises(ValueError):
            Registry(tools)
